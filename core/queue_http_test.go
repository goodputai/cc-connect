package core

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueHTTPWhitelist(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/fleet", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	for _, path := range []string{"/send", "/inject", "/cron/del", "/v1/board", "/v1/events", "/x/sessions"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		if response.Code != http.StatusNotFound {
			t.Errorf("%s returned %d; want 404", path, response.Code)
		}
	}
}

func TestQueueHTTPListenerAddress(t *testing.T) {
	for _, tc := range []struct {
		addr  string
		allow bool
	}{
		{"10.126.126.2:9830", true},
		{"127.12.34.56:9830", true},
		{"[::1]:9830", true},
		{"172.16.0.1:9830", true},
		{"172.31.255.255:9830", true},
		{"192.168.1.2:9830", true},
		{"100.127.255.255:9830", true},
		{"8.8.8.8:9830", false},
		{"[2001:4860:4860::8888]:9830", false},
		{"172.32.0.1:9830", false},
		{"100.128.0.1:9830", false},
		{"0.0.0.0:9830", false},
		{"[::]:9830", false},
		{":9830", false},
		{"example.com:9830", false},
	} {
		if err := validateQueueListenAddress(tc.addr); (err == nil) != tc.allow {
			t.Errorf("validateQueueListenAddress(%q) = %v, allow = %v", tc.addr, err, tc.allow)
		}
	}
	s := &APIServer{}
	if _, err := s.startQueueHTTP("8.8.8.8:9830", http.NewServeMux(), nil); err == nil ||
		!strings.Contains(err.Error(), "outside the permitted networks") {
		t.Fatalf("public IP startup = %v", err)
	}
}

func TestQueueFleetDropsStaleSessions(t *testing.T) {
	var reachable atomic.Bool
	reachable.Store(true)
	executor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !reachable.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "[{\"project\":\"p\",\"session_key\":\"test:chat:user\",\"state\":\"idle\"}]")
	}))
	defer executor.Close()
	fleet := queueFleet{
		peers: []*queueRemote{{name: "exec", url: executor.URL, client: executor.Client()}},
		nodes: make(map[string]queueFleetNode),
	}
	fleet.poll(context.Background())
	first := fleet.snapshot()[0]
	reachable.Store(false)
	fleet.poll(context.Background())
	failed := fleet.snapshot()[0]
	if !first.Reachable || first.FetchedAt == nil || len(first.Sessions) != 1 ||
		failed.Reachable || len(failed.Sessions) != 0 || failed.FetchedAt == nil ||
		!failed.FetchedAt.Equal(*first.FetchedAt) {
		t.Fatalf("first = %+v; failed = %+v", first, failed)
	}
}

func TestQueueFleetDepthLeavesSchedulerSnapshotUnchanged(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	env.mustEnqueue("waiting")
	fleet := queueFleet{
		peers: []*queueRemote{{name: qcLocal}},
		nodes: map[string]queueFleetNode{
			qcLocal: {Instance: qcLocal, Reachable: true, Sessions: []queueSession{
				{Project: qcProject, SessionKey: qcKey, State: "busy", TurnSource: "timer"},
			}},
		},
	}
	httpView := fleet.snapshot()
	env.c.applyDepth(httpView)
	if httpView[0].Sessions[0].QueueDepth != 1 || fleet.snapshot()[0].Sessions[0].QueueDepth != 0 {
		t.Fatal("serving queue depth changed the cached executor view")
	}
	// Direct negative control for applyDepth's own slices.Clone: sharing the backing slice must not mutate orig.
	orig := []queueSession{{Project: qcProject, SessionKey: qcKey, State: "busy", TurnSource: "timer"}}
	nodes := []queueFleetNode{{Instance: qcLocal, Reachable: true, Sessions: orig}}
	env.c.applyDepth(nodes)
	if nodes[0].Sessions[0].QueueDepth != 1 || orig[0].QueueDepth != 0 {
		t.Fatalf("applyDepth mutated caller backing slice: node=%d orig=%d", nodes[0].Sessions[0].QueueDepth, orig[0].QueueDepth)
	}
}

func TestQueueSessionSnapshotColdAndBusy(t *testing.T) {
	manager := NewSessionManager("")
	key := "test:chat:user"
	session := manager.GetOrCreateActive(key)
	manager.UpdateUserMeta(key, "user", "chat")
	rows := make(map[string]queueSession)
	manager.appendQueueSessions(rows)
	if row := rows[key]; row.State != "idle" || row.ChatName != "chat" {
		t.Fatalf("idle session = %+v", row)
	}
	if !session.TryLock() {
		t.Fatal("session is busy before test")
	}
	started := time.Now()
	session.setQueueTurn(started, "timer", "", queueDefaultStallAfter)
	manager.appendQueueSessions(make(map[string]queueSession))
	rows = make(map[string]queueSession)
	manager.appendQueueSessions(rows)
	if row := rows[key]; row.State != "busy" || row.TurnSource != "timer" ||
		row.TurnStartedAt == nil || !row.TurnStartedAt.Equal(started) {
		t.Fatalf("busy session = %+v", row)
	}
}

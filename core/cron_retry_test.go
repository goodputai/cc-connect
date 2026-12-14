package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const retryKey = "cron:daily-bug-scan:20261215T0310"

func offlineCron(t *testing.T) *fbEnv {
	t.Helper()
	e := newFBEnv(t)
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	return e
}

func TestCronRetryOfflineSnapshotDoesNotExhaustAtEnqueue(t *testing.T) {
	e := offlineCron(t)
	res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil || code != http.StatusCreated || res.Error != "" || len(e.notes) != 0 || e.c.lookup(res.ID).Executor == nil {
		t.Fatalf("offline snapshot caused premature failure: HTTP %d err=%v response=%+v alerts=%v", code, err, res, e.notes)
	}
}

func enqueueOfflineCron(t *testing.T, e *fbEnv) string {
	t.Helper()
	res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil || code != http.StatusCreated || res.Error != "" || !e.c.lookup(res.ID).waitingForProbe() {
		t.Fatalf("enqueue offline: HTTP %d err=%v res=%+v", code, err, res)
	}
	return res.ID
}

func TestCronRetryProbeRecoversWithoutPeriodicPoll(t *testing.T) {
	for _, tc := range []struct {
		name            string
		primary, backup bool
		want            string
	}{
		{"primary", true, false, "ser7"},
		{"backup", false, true, "n239"},
		{"both_prefer_primary", true, true, "ser7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newFBEnv(t)
			fleet := &queueFleet{nodes: make(map[string]queueFleetNode)}
			var probes atomic.Int32
			for _, target := range []queueSource{*cronFallbackReq(retryKey).Executor, cronFallbackReq(retryKey).FallbackExecutors[0]} {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != "GET" || r.URL.Path != "/x/sessions" {
						t.Errorf("unexpected probe %s %s", r.Method, r.URL.Path)
					}
					probes.Add(1)
					if (target.Instance == "ser7" && !tc.primary) || (target.Instance == "n239" && !tc.backup) {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					json.NewEncoder(w).Encode([]queueSession{{Project: target.Project, SessionKey: target.SessionKey, State: "idle"}})
				}))
				t.Cleanup(server.Close)
				fleet.peers = append(fleet.peers, &queueRemote{name: target.Instance, url: server.URL, client: server.Client()})
				fleet.nodes[target.Instance] = queueFleetNode{Instance: target.Instance, unreachableSince: &e.clock}
			}
			e.c.probeCron = fleet.probeCron
			e.c.views = func() map[string]queueView {
				views := make(map[string]queueView)
				for _, node := range fleet.snapshot() {
					views[node.Instance] = node.view()
				}
				return views
			}
			id := enqueueOfflineCron(t, e)
			e.advance(2999 * time.Millisecond)
			e.c.step(t.Context())
			if probes.Load() != 0 || len(e.sentInstances()) != 0 {
				t.Fatal("retried before backoff")
			}
			e.advance(time.Millisecond)
			e.c.step(t.Context())
			e.c.step(t.Context())
			dup, code, err := e.c.enqueue(cronFallbackReq(retryKey))
			e.c.step(t.Context())
			if err != nil || code != http.StatusOK || dup.ID != id || probes.Load() != 2 || len(e.c.items) != 1 {
				t.Fatalf("dup=%+v (%d,%v) probes=%d items=%d", dup, code, err, probes.Load(), len(e.c.items))
			}
			it := e.c.lookup(id)
			if got := e.sentInstances(); len(got) != 1 || got[0] != tc.want || it.StartedAt == nil || it.CronRetry != nil {
				t.Fatalf("dispatch=%v item=%+v", got, it)
			}
			if (tc.want == "ser7" && len(e.notes) != 0) || (tc.want == "n239" && (len(e.notes) != 1 || !strings.Contains(it.FallbackAlert, "定时任务降级"))) {
				t.Fatalf("alerts=%v", e.notes)
			}
			e.finish(id, queueReportDone, "", "ok")
			if e.c.lookup(id).Status != queueStatusDone {
				t.Fatal("recovered cron did not finish")
			}
		})
	}
}

func TestCronRetryExhaustionAndIdempotency(t *testing.T) {
	e := offlineCron(t)
	calls := 0
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { calls++; return e.c.views() }
	id := enqueueOfflineCron(t, e)
	for i, delay := range []time.Duration{3, 6, 12, 20} {
		e.advance(delay * time.Second)
		e.c.step(t.Context())
		e.c.step(t.Context())
		if calls != i+1 || (i < 3 && len(e.notes) > 0) {
			t.Fatalf("round=%d calls=%d alerts=%v", i+1, calls, e.notes)
		}
	}
	it := e.c.lookup(id)
	if it.Executor != nil || it.CronRetry != nil || it.Status != queueStatusQueued || len(it.FallbackHistory) != 2 ||
		!strings.Contains(it.LastError, "probes=4 elapsed=41s") || !strings.Contains(it.FallbackAlert, "定时任务全链路失败") {
		t.Fatalf("missing terminal evidence: %+v", it)
	}
	attempts := 0
	for _, h := range it.History {
		if strings.Contains(h.Note, "cron probe #") && strings.Contains(h.Note, "ser7/ser7-claude-ourzhishi=offline") && strings.Contains(h.Note, "n239/vps-haiku=offline") {
			attempts++
		}
	}
	dup, code, err := e.c.enqueue(cronFallbackReq(retryKey))
	if attempts != 4 || len(e.notes) != 1 || len(e.sentInstances()) != 0 || code != http.StatusOK || err != nil || dup.ID != id || dup.Error != it.LastError {
		t.Fatalf("attempts=%d alerts=%v dup=%+v HTTP %d err=%v", attempts, e.notes, dup, code, err)
	}
}

func TestCronRetryQueuedLossAndRestart(t *testing.T) {
	e := newFBEnv(t)
	res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil {
		t.Fatal(err)
	}
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	e.c.step(t.Context())
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { return e.c.views() }
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	reloaded, err := newQueueCenter(e.c.dir)
	if err != nil {
		t.Fatal(err)
	}
	reloaded.now, reloaded.halt, reloaded.spawn, reloaded.views, reloaded.startTurn = e.c.now, e.c.halt, e.c.spawn, e.c.views, e.c.startTurn
	reloaded.probeCron = func(context.Context, []queueSource) map[string]queueView {
		e.setReachable("ser7", true)
		return reloaded.views()
	}
	reloaded.step(t.Context())
	it := reloaded.lookup(res.ID)
	if !it.waitingForProbe() || it.CronRetry.Attempts != 1 {
		t.Fatalf("lost pending retry on restart: %+v", it)
	}
	e.advance(6 * time.Second)
	reloaded.step(t.Context())
	reloaded.step(t.Context())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
		t.Fatalf("restart dispatch=%v", got)
	}
}

func TestCronRetryGuards(t *testing.T) {
	t.Run("quota_with_backup_offline", func(t *testing.T) {
		e := newFBEnv(t)
		res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
		if err != nil {
			t.Fatal(err)
		}
		e.c.step(t.Context())
		e.setReachable("ser7", false)
		e.setReachable("n239", false)
		e.finish(res.ID, queueReportFailed, "quota_exceeded", "429 Individual quota reached")
		it := e.c.lookup(res.ID)
		if it.Executor != nil || it.CronRetry != nil || !strings.Contains(it.LastError, "quota_exceeded") {
			t.Fatalf("retried quota: %+v", it)
		}
	})
	t.Run("halt", func(t *testing.T) {
		e := offlineCron(t)
		e.halted[cronFallbackReq(retryKey).Executor.SessionKey] = true
		if _, code, err := e.c.enqueue(cronFallbackReq(retryKey)); code != http.StatusLocked || err == nil || len(e.c.items) > 0 {
			t.Fatalf("halted: HTTP %d err=%v", code, err)
		}
	})
	t.Run("halt_during_probe", func(t *testing.T) {
		e := offlineCron(t)
		id := enqueueOfflineCron(t, e)
		e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
			e.halted[cronFallbackReq(retryKey).Executor.SessionKey] = true
			e.setReachable("n239", true)
			return e.c.views()
		}
		e.advance(3 * time.Second)
		e.c.step(t.Context())
		it := e.c.lookup(id)
		if it.Executor != nil || it.CronRetry != nil || !strings.Contains(it.LastError, "stopped") || len(e.sentInstances()) != 0 {
			t.Fatalf("halt ignored: %+v", it)
		}
	})
	t.Run("unknown_target", func(t *testing.T) {
		e := offlineCron(t)
		delete(e.nodes, "n239")
		res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
		if err != nil || res.Error == "" || e.c.lookup(res.ID).CronRetry != nil {
			t.Fatalf("unknown: %+v err=%v", res, err)
		}
	})
	t.Run("non_cron", func(t *testing.T) {
		e := offlineCron(t)
		res, _, err := e.c.enqueue(cronFallbackReq("order:one"))
		if err != nil || res.Error == "" || e.c.lookup(res.ID).CronRetry != nil {
			t.Fatalf("order: %+v err=%v", res, err)
		}
	})
}

func TestCronRetryConcurrentEnqueueAndCancellation(t *testing.T) {
	for _, mode := range []string{"cancel_item", "stop_center", "recover"} {
		t.Run(mode, func(t *testing.T) {
			e := offlineCron(t)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			e.c.spawn = func(f func()) { go f() }
			entered := make(chan struct{}, 8)
			release := make(chan struct{})
			var probes atomic.Int32
			e.c.probeCron = func(probeCtx context.Context, targets []queueSource) map[string]queueView {
				probes.Add(1)
				entered <- struct{}{}
				select {
				case <-probeCtx.Done():
				case <-release:
				}
				// Even a late, successful response cannot override cancellation.
				e.setReachable("ser7", true)
				return e.c.views()
			}
			const n = 24
			var wg sync.WaitGroup
			var created atomic.Int32
			ids := make(chan string, n)
			for range n {
				wg.Go(func() {
					res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
					if err != nil || res.Error != "" || (code != http.StatusCreated && code != http.StatusOK) {
						t.Errorf("enqueue: res=%+v code=%d err=%v", res, code, err)
					}
					if code == http.StatusCreated {
						created.Add(1)
					}
					ids <- res.ID
				})
			}
			wg.Wait()
			close(ids)
			id := <-ids
			for other := range ids {
				if other != id {
					t.Fatalf("two IDs %s %s", id, other)
				}
			}
			if created.Load() != 1 || len(e.c.items) != 1 {
				t.Fatalf("created=%d items=%d", created.Load(), len(e.c.items))
			}
			e.advance(3 * time.Second)
			for range n {
				wg.Go(func() { e.c.step(ctx) })
			}
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("probe did not start")
			}
			wg.Wait()
			// Both the scheduler and duplicate requests must make progress
			// while the worker is blocked in network I/O.
			dup, code, err := e.c.enqueue(cronFallbackReq(retryKey))
			if err != nil || code != http.StatusOK || dup.ID != id {
				t.Fatalf("in flight: %d %+v %v", code, dup, err)
			}
			switch mode {
			case "cancel_item":
				if _, _, err := e.c.cancel(id, "cancel test"); err != nil {
					t.Fatal(err)
				}
			case "stop_center":
				stop()
			case "recover":
				covered, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261215T0311"))
				if err != nil || code != http.StatusOK || covered.ID != id {
					t.Fatalf("covered minute: %d %+v %v", code, covered, err)
				}
				close(release)
			}
			done := make(chan struct{})
			go func() { e.c.cronWG.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("probe did not exit")
			}
			if probes.Load() != 1 || len(e.c.cronProbes) != 0 {
				t.Fatalf("probes=%d pending=%d", probes.Load(), len(e.c.cronProbes))
			}
			it := e.c.lookup(id)
			if mode == "recover" {
				if it.CronCoveredThrough == "" || it.waitingForProbe() {
					t.Fatalf("lost edit: %+v", it)
				}
				e.c.spawn = func(f func()) { f() }
				for range n {
					wg.Go(func() { e.c.step(ctx) })
				}
				wg.Wait()
				if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
					t.Fatalf("double dispatch: %v", got)
				}
			} else if len(e.sentInstances()) != 0 || (mode == "cancel_item" && (it.Status != queueStatusCancelled || it.CronRetry != nil)) ||
				(mode == "stop_center" && (!it.waitingForProbe() || it.CronRetry.Attempts != 0)) {
				t.Fatalf("late result changed cancelled work: %+v", it)
			}
		})
	}
}

func TestCronRetryConfigurationAndDeadline(t *testing.T) {
	for _, tc := range [][2]string{{"0s", ""}, {"1s,-2s", ""}, {"x", ""}, {"1s", "1s"}, {"1s", "0s"}, {"1s", "6m"}, {"1s,1s,1s,1s,1s,1s,1s,1s,1s", ""}} {
		if _, err := parseCronRetry(tc[0], tc[1]); err == nil {
			t.Fatalf("invalid policy accepted: %v", tc)
		}
	}
	p, err := parseCronRetry("off", "")
	if err != nil || len(p.backoff) != 0 {
		t.Fatalf("off: %+v, %v", p, err)
	}
	e := offlineCron(t)
	e.c.cronRetry, err = parseCronRetry("1s,10s", "5s")
	if err != nil {
		t.Fatal(err)
	}
	id := enqueueOfflineCron(t, e)
	calls := 0
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { calls++; return e.c.views() }
	e.advance(time.Second)
	e.c.step(t.Context())
	e.advance(4 * time.Second)
	e.c.step(t.Context())
	if it := e.c.lookup(id); calls != 1 || it.Executor != nil || !strings.Contains(it.LastError, "probes=1 elapsed=5s") {
		t.Fatalf("deadline: calls=%d item=%+v", calls, it)
	}
}

func TestCronRetrySlowPeerDoesNotDiscardHealthyProbe(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("[]"))
	}))
	defer healthy.Close()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer slow.Close()
	fleet := queueFleet{nodes: make(map[string]queueFleetNode), peers: []*queueRemote{
		{name: "fast", url: healthy.URL, client: healthy.Client()},
		{name: "slow", url: slow.URL, client: slow.Client()},
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	views := fleet.probeCron(ctx, []queueSource{{Instance: "fast"}, {Instance: "slow"}})
	if !views["fast"].Reachable || views["slow"].Reachable || !fleet.snapshot()[0].Reachable {
		t.Fatal("healthy peer was not published to dispatch after sibling timed out")
	}
}

func TestCronRetryOlderPollCannotUndoRecovery(t *testing.T) {
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("[]"))
	}))
	defer s.Close()
	fleet := queueFleet{nodes: make(map[string]queueFleetNode), peers: []*queueRemote{{name: "peer", url: s.URL, client: s.Client()}}}
	var wg sync.WaitGroup
	wg.Go(func() { fleet.poll(t.Context()) })
	<-started
	fleet.probeCron(t.Context(), []queueSource{{Instance: "peer"}})
	close(release)
	wg.Wait()
	if !fleet.snapshot()[0].Reachable {
		t.Fatal("stale poll clobbered fresh view")
	}
}

func TestCronRetryNeverReplaysFailedTurn(t *testing.T) {
	e := newFBEnv(t)
	res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil {
		t.Fatal(err)
	}
	e.c.step(t.Context())
	e.finish(res.ID, queueReportFailed, queueReasonExecutorUnavail, "executor unreachable")
	if it := e.c.lookup(res.ID); it.Instance != "n239" || it.Status != queueStatusQueued {
		t.Fatalf("expected switched backup: %+v", it)
	}
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	e.c.step(t.Context())
	if it := e.c.lookup(res.ID); it.CronRetry != nil || it.Executor != nil {
		t.Fatalf("replayed a started turn: %+v", it)
	}
}

func TestCronRetryProbeRejectsDeterministicHTTP(t *testing.T) {
	e := offlineCron(t)
	id := enqueueOfflineCron(t, e)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer s.Close()
	fleet := queueFleet{nodes: make(map[string]queueFleetNode), peers: []*queueRemote{
		{name: "ser7", url: s.URL, client: s.Client()},
		{name: "n239", url: s.URL, client: s.Client()},
	}}
	e.c.probeCron = fleet.probeCron
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	if it := e.c.lookup(id); it.CronRetry != nil || it.Executor != nil || !strings.Contains(it.LastError, "probes=1") {
		t.Fatalf("retried HTTP 429: %+v", it)
	}
}

func TestCronRetryHTTPAckAndCenterShutdown(t *testing.T) {
	e := offlineCron(t)
	mux := http.NewServeMux()
	e.c.register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	remote := queueRemote{url: server.URL, client: server.Client()}
	req := cronFallbackReq(retryKey)
	requestCtx, endRequest := context.WithCancel(t.Context())
	res, code, err := remote.enqueueCron(requestCtx, req)
	endRequest()
	if err != nil || code != http.StatusCreated || res.Error != "" || !e.c.lookup(res.ID).waitingForProbe() {
		t.Fatalf("expected durable HTTP acceptance, got %+v HTTP %d err=%v", res, code, err)
	}

	entered := make(chan struct{})
	exited := make(chan struct{})
	e.c.probeCron = func(ctx context.Context, _ []queueSource) map[string]queueView {
		close(entered)
		<-ctx.Done()
		close(exited)
		return e.c.views()
	}
	e.c.spawn = func(f func()) { go f() }
	e.advance(3 * time.Second)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { e.c.run(ctx); close(done) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request cancellation lost the accepted job")
	}
	dupCtx, stop := context.WithTimeout(t.Context(), time.Second)
	dup, code, err := remote.enqueueCron(dupCtx, req)
	stop()
	if err != nil || code != http.StatusOK || dup.ID != res.ID {
		t.Fatalf("HTTP enqueue blocked behind probe: %+v HTTP %d err=%v", dup, code, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("center did not shut down")
	}
	select {
	case <-exited:
	default:
		t.Fatal("center returned before its probe exited")
	}
	if it := e.c.lookup(res.ID); !it.waitingForProbe() || it.CronRetry.Attempts != 0 || len(e.sentInstances()) != 0 || len(e.notes) > 0 {
		t.Fatalf("shutdown lost retry: %+v", it)
	}
}

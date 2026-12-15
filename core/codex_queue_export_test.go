package core

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Exercise the real executor and report classifier without opening a server.
// The adapter imports core, so the caller lives in the external test package.
func CheckCodexQueueReply(t *testing.T, agent Agent) {
	t.Helper()
	p := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
	e := NewEngine("test", agent, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	defer e.Stop()
	const key = "test:chat:owner"
	e.GetSessions().GetOrCreateActive(key)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	finished := make(chan queueTurnReport, 1)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx, func(_ context.Context, id, event string, report queueTurnReport) error {
		if event == "finished" {
			finished <- report
		}
		return nil
	})
	x.halt = func(string) (bool, error) { return false, nil }
	if _, code, err := x.accept(queueTurnRequest{ItemID: "q_parent", Project: "test", SessionKey: key, Prompt: "parent"}); err != nil || code != http.StatusAccepted {
		t.Fatalf("accept: %d %v", code, err)
	}
	select {
	case r := <-finished:
		tfWait(t, func() bool { return !e.GetSessions().LookupActive(key).Busy() })
		body := strings.Join(p.getSent(), "\n")
		t.Logf("queue=%s reason=%q tail=%q sent=%q", r.Status, r.Reason, r.Tail, body)
		if r.Status != "done" || r.Reason != "" || r.Tail != "PARENT_DONE" || strings.Count(body, "PARENT_DONE") != 1 || strings.Contains(body, "CHILD_PRIVATE") || strings.Contains(body, e.i18n.T(MsgEmptyResponse)) {
			t.Error("main turn must finish once with only its own answer")
		}
	case <-ctx.Done():
		t.Fatal("missing queue report")
	}
}

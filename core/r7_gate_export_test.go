package core

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type gateReplyPlatform struct {
	replyCtxRecordingPlatform
	calls atomic.Int32
}

func (p *gateReplyPlatform) ReconstructReplyCtx(string) (any, error)      { return "route", nil }
func (p *gateReplyPlatform) WithQueueReplyTracking(any, func(string)) any { return p.calls.Add(1) }

// Hold only the return of a real refusal. No production hook and no
// interception of the read loop, the start RPC or the event channel.
type gateAgent struct {
	Agent
	refused, release chan struct{}
}
type gateNativeBackend interface {
	AgentSession
	GoalTurnRunning
	NativeTurnProgress
	NativeInputReserver
	WorkStateNotifier
	turnTransport
	MidTurnMessageSender
	DeferredMessageSender
	GoalController
}
type gateBackend struct {
	gateNativeBackend
	gate *gateAgent
}

func (a *gateAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	s, err := a.Agent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &gateBackend{s.(gateNativeBackend), a}, nil
}
func (s *gateBackend) ReserveInput(acked uint64) (NativeInput, error) {
	t, err := s.gateNativeBackend.ReserveInput(acked)
	if err != nil {
		close(s.gate.refused)
		select {
		case <-s.gate.release:
		case <-time.After(7 * time.Second):
		}
	}
	return t, err
}

// Exercise the real executor and report classifier without opening a server.
// The adapter imports core, so the caller lives in the external test package.
func CheckR7QueueGate(t *testing.T, agent Agent, delay bool) {
	var gate *gateAgent
	if delay {
		gate = &gateAgent{agent, make(chan struct{}), make(chan struct{})}
		agent = gate
	}
	t.Helper()
	p := &gateReplyPlatform{}
	p.n = "test"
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
		if r.Status != "done" || r.Tail != "PARENT_DONE" {
			t.Fatal(r)
		}
	case <-ctx.Done():
		t.Fatal("first turn timeout")
	}
	tfWait(t, func() bool {
		x.mu.Lock()
		busy := len(x.items) > 0
		x.mu.Unlock()
		e.interactiveMu.Lock()
		state := e.interactiveStates[key]
		e.interactiveMu.Unlock()
		if state == nil || busy {
			return false
		}
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.agentSession.(GoalTurnRunning).GoalTurnRunning()
	})
	if _, code, err := x.accept(queueTurnRequest{ItemID: "q_next", Project: "test", SessionKey: key, Prompt: "Q"}); err != nil || code != http.StatusAccepted {
		t.Fatalf("Q accept %d %v", code, err)
	}
	checkFailure := func() {
		select {
		case r := <-finished:
			if r.Status != queueReportFailed || strings.Contains(r.Tail, "B_TAIL") || strings.Contains(r.Reason, "delivery_unconfirmed") {
				t.Fatalf("Q was not started: %+v", r)
			}
			t.Logf("Q report %s/%s tail=%q", r.Status, r.Reason, r.Tail)
		case <-ctx.Done():
			t.Fatal("Q must not wait for B")
		}
	}
	if delay {
		select {
		case <-gate.refused:
		case <-ctx.Done():
			t.Fatal("Q never refused")
		}
	} else {
		checkFailure()
	}
	if err := os.WriteFile(os.Getenv("R7_GATE"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	tfWait(t, func() bool {
		for _, r := range p.recordedEvents() {
			if strings.Contains(r.content, "B_TAIL") {
				return true
			}
		}
		return false
	})
	if delay {
		close(gate.release)
		checkFailure()
	}
	if p.calls.Load() != 2 {
		t.Fatalf("want two different targets, got %d", p.calls.Load())
	}
	counts := map[string]int{}
	for _, r := range p.recordedEvents() {
		if strings.Contains(r.content, "CHILD_PRIVATE") {
			t.Fatal("child output leaked")
		}
		for _, part := range []string{"PARENT_DONE", "B_TAIL"} {
			if strings.Contains(r.content, part) {
				counts[part]++
				if r.replyCtx != int32(1) {
					t.Errorf("%s delivered to %v instead of original target", part, r.replyCtx)
				}
			}
		}
	}
	if counts["PARENT_DONE"] != 1 || counts["B_TAIL"] != 1 {
		t.Fatalf("lost or repeated parent output %v", counts)
	}
	written, err := os.ReadFile(os.Getenv("R7_GATE") + ".writes")
	if err != nil || string(written) != "1" {
		t.Fatalf("start writes %q err=%v", written, err)
	}
}

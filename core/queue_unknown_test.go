package core

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestDirectSteerUnknownContinuation(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	c, ctx := env.c, context.Background()
	id := env.mustEnqueue("order")
	c.step(ctx)
	const unknown, normal = "NOT_TO_BE_REPLAYED", "DURABLE_INSTRUCTION"
	writes := 0
	c.steerTurn = func(_ context.Context, _ string, req queueSteerTurnRequest) (int, error) {
		if req.Prompt == unknown {
			writes++
			return http.StatusBadGateway, context.DeadlineExceeded
		}
		return http.StatusConflict, errQueueNotRunning
	}
	if rec, code, err := c.steer(ctx, id, queueSteerRequest{Key: "direct", Prompt: unknown}); err == nil || code != http.StatusBadGateway || rec.State != queueSteerPending {
		t.Fatalf("expected pending direct input, got %+v %d %v", rec, code, err)
	}
	rec, code, err := c.appendOrder(ctx, id, queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "normal", Prompt: normal, Source: w6Source()}})
	if err != nil || code != http.StatusOK || rec.Number <= 0 {
		t.Fatalf("missing durable append: %+v %d %v", rec, code, err)
	}
	env.finish(id, queueReportDone, "no receipt")
	if env.status(id) != queueStatusQueued {
		t.Fatal("continuation not queued")
	}
	sibling := env.mustEnqueue("sibling")
	c.mu.Lock()
	peer := c.items[sibling].clone()
	c.prepareDispatchLocked(peer)
	c.mu.Unlock()
	c.step(ctx)
	item := c.lookup(id)
	if len(env.sent) != 2 || env.sent[1].ItemID != id || env.sent[0].Attempt == env.sent[1].Attempt || writes != 1 || item.Steers[0].State != queueSteerPending || item.Steers[0].Number != 0 {
		t.Fatalf("incorrect retry or lost pending record: %v, writes=%d, records=%+v", env.sent, writes, item.Steers)
	}
	for name, body := range map[string]string{"continuation": env.sent[1].DispatchPrompt, "inline": peer.DispatchBody} {
		if !strings.Contains(body, normal) {
			t.Errorf("%s lost numbered append", name)
		}
		if strings.Contains(body, unknown) {
			t.Errorf("%s replayed unconfirmed direct input", name)
		}
	}
}

type unknownSteerError struct{ error }

func (unknownSteerError) DeliveryUncertain() bool { return true }

type uncertainSteerSession struct {
	injectRecordingSession
	written, release chan struct{}
}

func (s *uncertainSteerSession) SendMidTurn(prompt, id string, _ []ImageAttachment, _ []FileAttachment) error {
	s.sent = append(s.sent, prompt)
	close(s.written)
	<-s.release
	return unknownSteerError{context.DeadlineExceeded}
}

func TestQueueSteerUnconfirmedSurvivesSideSession(t *testing.T) {
	e := newTestEngine()
	key := qcKey + "#queue:s99"
	o := &queueTurnObservation{}
	as := &uncertainSteerSession{written: make(chan struct{}), release: make(chan struct{})}
	e.interactiveStates[key] = &interactiveState{agentSession: as, midTurnReady: true, queueTurn: o}
	entry := &queueExecution{engine: e, observation: o, key: key, request: queueTurnRequest{NewSession: true, Attempt: "1"}, start: queueTurnReport{TurnID: "A"}}
	x := &queueExecutor{items: map[string]*queueExecution{"q": entry}}
	req := queueSteerTurnRequest{ItemID: "q", queueSteerRecord: queueSteerRecord{Attempt: "1", TurnID: "A", queueSteerRequest: queueSteerRequest{Key: "once", Prompt: "text"}}}
	call := func(ctx context.Context) int { code, _ := x.steer(ctx, req); return code }
	ctx := context.Background()
	returned := make(chan int, 1)
	go func() { returned <- call(ctx) }()
	<-as.written
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if got := call(canceled); got != http.StatusGatewayTimeout {
		t.Fatalf("canceled waiter: %d", got)
	}
	close(as.release)
	if got := <-returned; got != http.StatusBadGateway {
		t.Fatalf("initial: %d", got)
	}
	delete(e.interactiveStates, key)
	if got := call(ctx); got != http.StatusBadGateway {
		t.Fatalf("removed side session: %d", got)
	}
	req.Prompt = "different"
	if got := call(ctx); got != http.StatusConflict {
		t.Fatalf("different prompt: %d", got)
	}
	req.Prompt = "text"
	delete(x.items, "q")
	if got := call(ctx); got != http.StatusBadGateway || len(as.sent) != 1 {
		t.Fatalf("entry gone: %d sends=%v", got, as.sent)
	}
}

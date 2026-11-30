package core

import (
	"context"
	"net/http"
	"testing"
)

func TestQueueSteerOnlyAffectsNamedRunningAttempt(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("steer-target", withWake)
	eng := newTestEngine()
	running := &queueTurnObservation{}
	rec := &midTurnRecordingSession{}
	state := &interactiveState{agentSession: rec, midTurnReady: true, queueTurn: running}
	eng.interactiveStates[qcKey] = state
	x := &queueExecutor{items: make(map[string]*queueExecution)}
	e.c.steerTurn = func(ctx context.Context, _ string, req queueSteerTurnRequest) (int, error) {
		return x.steer(ctx, req)
	}
	ctx := context.Background()
	req := queueSteerRequest{Key: "append-1", Prompt: "carry this into the running task"}
	if _, code, _ := e.c.steer(ctx, id, req); code != http.StatusConflict {
		t.Fatalf("before start: HTTP %d", code)
	}
	e.c.step(ctx)
	item := e.c.lookup(id)
	x.items[id] = &queueExecution{engine: eng, key: qcKey, observation: running,
		request: queueTurnRequest{Attempt: item.Attempt}, start: queueTurnReport{TurnID: item.TurnID}}
	for i := 0; i < 2; i++ {
		if result, code, err := e.c.steer(ctx, id, req); code != http.StatusOK || err != nil || result.State != queueSteerInjected {
			t.Fatalf("steer %d: HTTP %d, %+v, %v", i, code, result, err)
		}
	}
	if len(rec.sent) != 1 || rec.sent[0] != req.Prompt {
		t.Fatalf("sent %v", rec.sent)
	}
	if got := e.c.lookup(id); len(got.Steers) != 1 || got.Status != queueStatusRunning || got.TurnID != item.TurnID {
		t.Fatalf("unexpected item after append: %+v", got)
	}
	// The old execution is still indexed, but the engine switched turns.
	state.queueTurn = &queueTurnObservation{}
	if _, code, _ := e.c.steer(ctx, id, queueSteerRequest{Key: "append-2", Prompt: "wrong turn"}); code != http.StatusConflict || len(rec.sent) != 1 {
		t.Fatalf("different turn: HTTP %d, sent %v", code, rec.sent)
	}
	e.finish(id, queueReportDone, "finished")
	if _, code, _ := e.c.steer(ctx, id, queueSteerRequest{Key: "append-3", Prompt: "too late"}); code != http.StatusConflict {
		t.Fatalf("after completion: HTTP %d", code)
	}
	if got := e.c.lookup(id); got.Status != queueStatusDone || len(got.Steers) != 2 || got.Steers[0].State != queueSteerInjected {
		t.Fatalf("completion lost append record: %+v", got)
	}
}

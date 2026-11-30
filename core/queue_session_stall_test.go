package core

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestQueueDirectStallWarnsOnceAndStopsOnlyWithWaitingItem(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	e.c.stallAfter, e.c.stopAfter = time.Minute, 2*time.Minute
	e.c.stallNotifyInstance, e.c.stallNotifySession = qcLocal, qcSrcKey
	ctx := context.Background()
	row := func(start, event time.Time) {
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy", TurnSource: "human",
			TurnStartedAt: &start, LastEventAt: &event,
		}
	}
	start := e.clock
	row(start, start)
	var stopped []queueSessionStopRequest
	e.c.stopSession = func(_ context.Context, instance string, req queueSessionStopRequest) error {
		if instance != qcLocal {
			t.Fatalf("unexpected instance %s", instance)
		}
		stopped = append(stopped, req)
		e.idle(qcProject, qcKey)
		return nil
	}
	wakeCount := func() int {
		count := 0
		for _, item := range e.c.items {
			if strings.HasPrefix(item.IdempotencyKey, sessionStallReceiptPrefix) {
				count++
				if item.Executor.SessionKey != qcSrcKey || !strings.Contains(item.Prompt, qcKey) {
					t.Fatalf("wrong warning %+v", item)
				}
			}
		}
		return count
	}
	e.advance(time.Minute + time.Second)
	e.c.step(ctx)
	e.advance(time.Minute)
	e.c.step(ctx)
	if wakeCount() != 1 || len(stopped) != 0 {
		t.Fatalf("no waiting item: wakes=%d stops=%v", wakeCount(), stopped)
	}
	// A new event resets the inactivity timeout without repeating the notice.
	row(start, e.clock)
	waiting := e.mustEnqueue("waiting", withWake)
	e.c.step(ctx)
	if wakeCount() != 1 || len(stopped) != 0 {
		t.Fatalf("resumed activity: wakes=%d stops=%v", wakeCount(), stopped)
	}
	e.advance(2 * time.Minute)
	e.c.step(ctx)
	if len(stopped) != 1 || !stopped[0].TurnStartedAt.Equal(start) || wakeCount() != 1 {
		t.Fatalf("stop exact turn: wakes=%d stops=%v", wakeCount(), stopped)
	}
	e.c.step(ctx)
	if it := e.c.lookup(waiting); it.StartedAt == nil {
		t.Fatalf("waiting item did not start: %+v", it)
	}
}

func TestQueueDirectStallUsesMostRecentDispatchSource(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	e.c.stallNotifyInstance, e.c.stallNotifySession = qcLocal, qcSrcKey
	const recent = "feishu:oc_latest:ou_z"
	e.idle(qcProject, recent)
	e.mustEnqueue("older", withWake)
	e.mustEnqueue("recent", func(req *queueEnqueueRequest) {
		req.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: recent}
	})
	start := e.clock
	e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "busy",
		TurnStartedAt: &start, LastEventAt: &start}
	e.advance(e.c.stallAfter + time.Second)
	e.c.step(context.Background())
	for _, item := range e.c.items {
		if strings.HasPrefix(item.IdempotencyKey, sessionStallReceiptPrefix) {
			if item.Executor.SessionKey != recent {
				t.Fatalf("wake target = %s, want %s", item.Executor.SessionKey, recent)
			}
			return
		}
	}
	t.Fatal("stall receipt missing")
}

func TestQueueDirectStopRejectsNewTurnAndNewActivity(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	go e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "direct", Content: "HOLD",
		ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, a, "HOLD")
	row := e.queueSessionSnapshot()[key]
	if row.TurnStartedAt == nil || row.LastEventAt == nil {
		t.Fatalf("direct turn missing from fleet: %+v", row)
	}
	x := &queueExecutor{api: &APIServer{engines: map[string]*Engine{"test": e}}, halt: func(string) (bool, error) { return false, nil }}
	ctx := context.Background()
	req := queueSessionStopRequest{Project: "test", SessionKey: key,
		TurnStartedAt: row.TurnStartedAt.Add(-time.Second), LastEventAt: *row.LastEventAt}
	if code, _ := x.stopSession(ctx, req); code != http.StatusConflict {
		t.Fatalf("old turn: HTTP %d", code)
	}
	req.TurnStartedAt = *row.TurnStartedAt
	e.sessions.LookupActive(key).recordQueueEvent(row.LastEventAt.Add(time.Second))
	if code, _ := x.stopSession(ctx, req); code != http.StatusConflict {
		t.Fatalf("new event: HTTP %d", code)
	}
	req.LastEventAt = row.LastEventAt.Add(time.Second)
	if code, err := x.stopSession(ctx, req); code != http.StatusAccepted || err != nil {
		t.Fatalf("matching quiet turn: HTTP %d: %v", code, err)
	}
	qxIdle(t, e, key)
}

package core

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestQueueToolStepLimitEndsOnlyActiveOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	engine, platform, agent := qxEnv(t)
	engine.SetMaxToolStepsPerTurn(2)
	const key = "test:chat:commander"
	engine.ReceiveMessage(platform, &Message{
		Platform: "test", SessionKey: key, UserID: "commander", Content: "seed",
		ReplyCtx: tfContext{"chat", "", "root"},
	})
	tfNext(t, agent, "seed").s.finish("ready")
	qxIdle(t, engine, key)
	logical := engine.GetSessions().GetOrCreateActive(key)

	board := newQCEnv(t, t.TempDir())
	board.idle(qcProject, key)
	sameLane := func(req *queueEnqueueRequest) { req.SessionKey = key }
	head := board.mustEnqueue("cap primary", sameLane)
	follow := board.mustEnqueue("next order", sameLane)
	notice := board.mustEnqueue("auto offer only", sameLane, func(req *queueEnqueueRequest) { req.Coalesce = true })
	reports := make(chan qxReport, 8)
	executor := newQueueExecutor(&APIServer{engines: map[string]*Engine{qcProject: engine}}, ctx,
		func(_ context.Context, id, event string, body queueTurnReport) error {
			if code, err := board.c.report(id, event, body); code != http.StatusOK || err != nil {
				return fmt.Errorf("queue report %s %s: HTTP %d: %v", id, event, code, err)
			}
			reports <- qxReport{id, event, body}
			return nil
		})
	executor.halt = func(string) (bool, error) { return false, nil }
	board.c.startTurn = func(_ context.Context, _ string, req queueTurnRequest) (queueTurnReport, int, error) {
		return executor.accept(req)
	}
	awaitReport := func(id, event string) queueTurnReport {
		t.Helper()
		select {
		case got := <-reports:
			if got.item != id || got.event != event {
				t.Fatalf("report = %+v, want %s %s", got, id, event)
			}
			return got.body
		case <-time.After(5 * time.Second):
			t.Fatalf("no %s report for %s", event, id)
			return queueTurnReport{}
		}
	}

	board.c.step(ctx)
	turn := tfNext(t, agent, "cap primary")
	awaitReport(head, "started")
	if refs := board.c.lookup(head).CoalescedCompletions; len(refs) != 1 || refs[0].ID != notice {
		t.Fatalf("expected one automatic companion in the interrupted turn: %+v", refs)
	}
	// Even a durable append that was never acknowledged must not requeue a
	// deliberate stop. Its content is kept in history for the handoff.
	appendQueueTestOrder(t, board, head, "unread handoff detail")
	if got := board.c.lookup(head).appendCount(); got != 1 {
		t.Fatalf("expected one unread append, got %d", got)
	}
	for range 3 {
		turn.s.events <- Event{Type: EventToolUse, ToolName: "fixture"}
	}
	report := awaitReport(head, "finished")
	if report.Status != queueReportDone || report.Reason != queueReasonToolStepLimit ||
		report.QueueReceipt != nil || !strings.Contains(report.Tail, "超步数，请把剩余执行写成令派给 codex") || turn.s.Alive() {
		t.Fatalf("guard did not close backend and report a terminal handoff: %+v", report)
	}
	if item := board.c.lookup(head); item.Status != queueStatusDone || item.ReadThrough != 0 ||
		len(item.CoalescedCompletions) != 0 || item.appendCount() != 1 {
		t.Fatalf("interrupted order did not settle without retry: %s/%s read=%d refs=%v",
			item.Status, item.Result, item.ReadThrough, item.CoalescedCompletions)
	}
	if board.status(follow) != queueStatusQueued || board.status(notice) != queueStatusQueued {
		t.Fatal("unprocessed siblings changed state")
	}
	qxIdle(t, engine, key)
	tfWait(t, func() bool {
		executor.mu.Lock()
		defer executor.mu.Unlock()
		return len(executor.items) == 0
	})
	board.c.step(ctx)
	next := tfNext(t, agent, "next order")
	awaitReport(follow, "started")
	if next.s == turn.s || engine.GetSessions().GetOrCreateActive(key) != logical {
		t.Fatal("next order did not reuse the logical session with a new backend")
	}
	next.s.finish("next order delivered")
	if got := awaitReport(follow, "finished"); got.Status != queueReportDone {
		t.Fatalf("next order did not finish: %+v", got)
	}
	qxIdle(t, engine, key)
	tfWait(t, func() bool {
		executor.mu.Lock()
		defer executor.mu.Unlock()
		return len(executor.items) == 0
	})
}

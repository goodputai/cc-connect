package core

import (
	"context"
	"encoding/json"
	"errors"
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
	for range 3 {
		turn.s.events <- Event{Type: EventToolUse, ToolName: "fixture"}
	}
	report := awaitReport(head, "finished")
	if report.Status != queueReportDone || report.Reason != queueReasonToolStepLimit ||
		report.QueueReceipt != nil || !strings.Contains(report.Tail, "超步数，请把剩余执行写成令派给 codex") || turn.s.Alive() {
		t.Fatalf("guard did not close backend and report a terminal handoff: %+v", report)
	}
	if item := board.c.lookup(head); item.Status != queueStatusDone || item.Result != queueResultDelivered ||
		item.Reason != queueReasonToolStepLimit || len(item.CoalescedCompletions) != 0 {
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

func TestIndependentReview_UnreadAppendCannotBeDelivered(t *testing.T) {
	dir := t.TempDir()
	board := newQCEnv(t, dir)
	board.idle(qcProject, qcKey)
	id := board.mustEnqueue("guarded main order")
	dependent := board.mustEnqueue("dependent order", func(req *queueEnqueueRequest) {
		req.WaitsOn = &queueWaits{IDs: []string{id}}
	})
	board.c.step(context.Background())
	const appendText = "unread change to current work"
	appendQueueTestOrder(t, board, id, appendText)
	current := board.c.lookup(id)
	body := queueTurnReport{
		Status: queueReportDone, Reason: queueReasonToolStepLimit, Attempt: current.Attempt,
		Tail:         "超步数，请把剩余执行写成令派给 codex",
		QueueReceipt: &queueTurnReceipt{ReadThrough: 1},
	}
	if code, err := board.c.report(id, "finished", body); code != http.StatusOK || err != nil {
		t.Fatalf("finish HTTP %d: %v", code, err)
	}

	board = newQCEnv(t, dir)
	board.idle(qcProject, qcKey)
	item := board.c.lookup(id)
	if item.Status != queueStatusQueued || !item.RetryHeld || item.Result == queueResultDelivered ||
		item.Reason != queueReasonToolStepLimit || item.ReadThrough != 0 || item.appendCount() != 1 {
		t.Fatalf("guarded primary must preserve its unread append on hold: %s/%s held=%v read=%d/%d",
			item.Status, item.Result, item.RetryHeld, item.ReadThrough, item.appendCount())
	}
	board.c.step(context.Background())
	if got := board.sentIDs(); len(got) != 0 {
		t.Fatalf("held primary or its dependency was dispatched: %v", got)
	}

	target := &queueSource{Instance: item.Instance, Project: qcProject, SessionKey: qcKey + "-handoff"}
	board.idle(target.Project, target.SessionKey)
	assignment, err := json.Marshal(target)
	if err != nil {
		t.Fatal(err)
	}
	if _, code, err := board.c.patch(id, queuePatchRequest{Executor: assignment}); code != http.StatusOK || err != nil {
		t.Fatalf("reassign HTTP %d: %v", code, err)
	}
	board.c.step(context.Background())
	if item = board.c.lookup(id); item.Status != queueStatusRunning ||
		!strings.Contains(item.DispatchBody, appendText) || item.DispatchAppendThrough != 1 {
		t.Fatalf("reassigned turn did not dispatch the retained append: %+v", item)
	}
	body = queueTurnReport{Status: queueReportDone, Attempt: item.Attempt, Tail: "processed the append",
		QueueReceipt: &queueTurnReceipt{ReadThrough: 1}}
	if code, err := board.c.report(id, "finished", body); code != http.StatusOK || err != nil {
		t.Fatalf("finish after reassignment HTTP %d: %v", code, err)
	}
	board.c.step(context.Background())
	if item = board.c.lookup(dependent); item.Status != queueStatusRunning {
		t.Fatalf("verified delivery did not release the dependency: %+v", item)
	}
}

func TestToolStepLimitScheduledOutcome(t *testing.T) {
	for _, kind := range []string{"cron", "timer"} {
		for _, mode := range []string{"reuse", "new_per_run"} {
			for _, mute := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/mute=%v", kind, mode, mute), func(t *testing.T) {
					engine, platform, agent := qxEnv(t)
					engine.SetMaxToolStepsPerTurn(1)
					const key = "test:chat:commander"
					engine.ReceiveMessage(platform, &Message{
						Platform: "test", SessionKey: key, UserID: "commander", Content: "seed",
						ReplyCtx: tfContext{"chat", "", "root"},
					})
					tfNext(t, agent, "seed").s.finish("ready")
					qxIdle(t, engine, key)
					silent := true
					done := make(chan error, 1)
					go func() {
						if kind == "cron" {
							done <- engine.ExecuteCronJob(&CronJob{ID: "guarded", SessionKey: key, Prompt: "scheduled", SessionMode: mode, Mute: mute, Silent: &silent})
						} else {
							done <- engine.ExecuteTimerJob(&TimerJob{ID: "guarded", SessionKey: key, Prompt: "scheduled", SessionMode: mode, Mute: mute, Silent: &silent})
						}
					}()
					turn := tfNext(t, agent, "scheduled")
					for range 2 {
						turn.s.events <- Event{Type: EventToolUse, ToolName: "fixture"}
					}
					select {
					case err := <-done:
						if !errors.Is(err, ErrToolStepLimit) || !strings.Contains(err.Error(), "超步数，请把剩余执行写成令派给 codex") {
							t.Fatalf("scheduled turn result = %v, want explicit tool limit error", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("scheduled turn did not release")
					}
					got := strings.Contains(strings.Join(platform.getSent(), "\n"), "超步数，请把剩余执行写成令派给 codex")
					if got == mute {
						t.Fatalf("chat handoff sent=%t; mute=%t", got, mute)
					}
				})
			}
		}
	}
}

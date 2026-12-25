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
		report.QueueReceipt != nil || !strings.Contains(report.Tail, "This turn stopped after exceeding 2 tool calls.") ||
		strings.Contains(strings.ToLower(report.Tail), "codex") || turn.s.Alive() {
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
		Tail:         "This turn stopped after exceeding 2 tool calls.",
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
						if !errors.Is(err, ErrToolStepLimit) || !strings.Contains(err.Error(), "This turn stopped after exceeding 1 tool calls.") ||
							strings.Contains(strings.ToLower(err.Error()), "codex") {
							t.Fatalf("scheduled turn result = %v, want explicit tool limit error without codex handoff", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("scheduled turn did not release")
					}
					sent := strings.Join(platform.getSent(), "\n")
					got := strings.Contains(sent, "This turn stopped after exceeding 1 tool calls.")
					if got == mute {
						t.Fatalf("chat handoff sent=%t; mute=%t", got, mute)
					}
					if got && strings.Contains(strings.ToLower(sent), "codex") {
						t.Fatalf("chat handoff still references codex: %s", sent)
					}
				})
			}
		}
	}
}

func holdR2Order(t *testing.T, board *qcEnv, prompt, priority string, source *queueSource) (string, queueAppendMatch) {
	t.Helper()
	id := board.mustEnqueue(prompt, func(req *queueEnqueueRequest) {
		req.Priority, req.Source = priority, source
	})
	board.c.step(context.Background())
	item := board.c.lookup(id)
	if item.Status != queueStatusRunning {
		t.Fatalf("order %s did not dispatch: %s", id, item.Status)
	}
	appendSource := source
	if appendSource == nil {
		appendSource = w6Source()
	}
	req := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "first", Prompt: "first unread append", Source: appendSource}}
	if _, code, err := board.c.appendOrder(context.Background(), id, req); code != http.StatusOK || err != nil {
		t.Fatalf("first append = HTTP %d, %v", code, err)
	}
	body := queueTurnReport{Status: queueReportDone, Reason: queueReasonToolStepLimit, Attempt: item.Attempt, Tail: "tool guard stopped"}
	if code, err := board.c.report(id, "finished", body); code != http.StatusOK || err != nil {
		t.Fatalf("finish = HTTP %d, %v", code, err)
	}
	if item := board.c.lookup(id); !item.RetryHeld || item.appendCount() != 1 {
		t.Fatalf("setup did not hold unread append: %+v", item)
	}
	board.idle(qcProject, qcKey)
	return id, req
}

func TestR2ExplicitAppendResumesHeldOrder(t *testing.T) {
	dir := t.TempDir()
	board := newQCEnv(t, dir)
	board.idle(qcProject, qcKey)
	source := w6Source()
	id, old := holdR2Order(t, board, "explicitly resume", "P2", source)

	board = newQCEnv(t, dir)
	board.idle(qcProject, qcKey)
	appendOrder := func(req queueAppendMatch, want int) queueAppendResponse {
		t.Helper()
		got, code, err := board.c.appendOrder(context.Background(), id, req)
		if code != want || (err == nil) != (want == http.StatusOK) {
			t.Fatalf("append %q HTTP %d (%v), want %d", req.Key, code, err, want)
		}
		return got
	}
	if got := appendOrder(old, http.StatusOK); got.Number != 1 || !board.c.lookup(id).RetryHeld {
		t.Fatal("replaying the original append released a held order")
	}
	req := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "resume", Prompt: "second unread append", Source: source}}
	other := req
	other.Source = &queueSource{Instance: source.Instance, Project: source.Project, SessionKey: source.SessionKey + "-other"}
	appendOrder(other, http.StatusForbidden)
	if item := board.c.lookup(id); !item.RetryHeld || item.appendCount() != 1 {
		t.Fatal("an unauthorized append changed the held order")
	}

	if got := appendOrder(req, http.StatusOK); got.Number != 2 {
		t.Fatalf("resume append number = %d, want 2", got.Number)
	}
	board = newQCEnv(t, dir)
	board.idle(qcProject, qcKey)
	item := board.c.lookup(id)
	if item.RetryHeld || item.appendCount() != 2 || item.ReadThrough != 0 {
		t.Fatalf("explicit append did not durably resume held order: held=%t appends=%d read=%d", item.RetryHeld, item.appendCount(), item.ReadThrough)
	}
	if got := appendOrder(req, http.StatusOK); got.Number != 2 || board.c.lookup(id).appendCount() != 2 {
		t.Fatal("idempotent resume append duplicated an entry")
	}
	board.c.step(context.Background())
	item = board.c.lookup(id)
	if item.Status != queueStatusRunning || item.DispatchAppendThrough != 2 ||
		!strings.Contains(item.DispatchBody, old.Prompt) || !strings.Contains(item.DispatchBody, req.Prompt) {
		t.Fatalf("resumed turn did not receive both unread appends: %+v", item)
	}
}

func TestR2HeldOrdersConsumeAllAdmissionSlots(t *testing.T) {
	board := newQCEnv(t, t.TempDir())
	board.idle(qcProject, qcKey)
	source := w6Source()
	var normal, urgent string
	for i := range queueLaneLimit {
		priority := "P2"
		if i >= queueLaneNormalLimit {
			priority = "P0"
		}
		var src *queueSource
		if i == 0 || i == queueLaneNormalLimit {
			src = source
		}
		id, _ := holdR2Order(t, board, fmt.Sprintf("held-%d", i), priority, src)
		switch i {
		case 0:
			normal = id
		case queueLaneNormalLimit:
			urgent = id
		}
	}
	enqueue := func(name, priority string, want int) string {
		t.Helper()
		result, code := board.enqueue(name, func(req *queueEnqueueRequest) { req.Priority = priority })
		if code != want {
			t.Fatalf("%s new %s order = HTTP %d, want %d", name, priority, code, want)
		}
		return result.ID
	}
	first := enqueue("new-p2", "P2", http.StatusCreated)
	enqueue("new-p0", "P0", http.StatusCreated)
	for i := 2; i < queueLaneNormalLimit; i++ {
		enqueue(fmt.Sprintf("fill-normal-%d", i), "P2", http.StatusCreated)
	}
	enqueue("p2-full", "P2", http.StatusTooManyRequests)
	for i := queueLaneNormalLimit; i < queueLaneLimit; i++ {
		enqueue(fmt.Sprintf("fill-urgent-%d", i), "P0", http.StatusCreated)
	}
	enqueue("p0-full", "P0", http.StatusTooManyRequests)

	appendReq := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "resume", Prompt: "resume from source", Source: source}}
	assignment, err := json.Marshal(board.c.lookup(normal).Executor)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{normal, urgent} {
		if _, code, err := board.c.appendOrder(context.Background(), id, appendReq); code != http.StatusTooManyRequests {
			t.Fatalf("full lane resumed %s by append: HTTP %d %v, want 429", id, code, err)
		}
		if _, code, err := board.c.patch(id, queuePatchRequest{Executor: assignment}); code != http.StatusTooManyRequests {
			t.Fatalf("full lane resumed %s by same-lane reassignment: HTTP %d %v, want 429", id, code, err)
		}
		if item := board.c.lookup(id); !item.RetryHeld || item.appendCount() != 1 {
			t.Fatalf("rejected recovery mutated the held order: %+v", item)
		}
	}
	if _, code, err := board.c.cancel(first, "make room for resumed urgent order"); code != http.StatusOK {
		t.Fatalf("cancel = HTTP %d, %v", code, err)
	}
	if _, code, err := board.c.appendOrder(context.Background(), urgent, appendReq); code != http.StatusOK || err != nil {
		t.Fatalf("urgent restore with room = HTTP %d, %v", code, err)
	}
	enqueue("p0-restored-slot", "P0", http.StatusTooManyRequests)
}

func TestR3ReassignClearsHeldError(t *testing.T) {
	dir := t.TempDir()
	board := newQCEnv(t, dir)
	id, _ := holdR2Order(t, board, "reassign held", "P2", nil)
	old := board.c.lookup(id)
	if old.LastError == "" {
		t.Fatal("held order has no pause reason")
	}
	assignment, err := json.Marshal(old.Executor)
	if err != nil {
		t.Fatal(err)
	}
	if _, code, err := board.c.patch(id, queuePatchRequest{Executor: assignment}); code != http.StatusOK || err != nil {
		t.Fatalf("reassign HTTP %d: %v", code, err)
	}
	recovered := newQCEnv(t, dir).c.lookup(id)
	if recovered.RetryHeld || recovered.LastError != "" || recovered.appendCount() != 1 {
		t.Fatalf("reassignment retained stale pause error or lost the append: held=%t error=%q appends=%d",
			recovered.RetryHeld, recovered.LastError, recovered.appendCount())
	}
	for _, event := range recovered.History {
		if event.Note == old.LastError {
			return
		}
	}
	t.Fatal("reassignment erased the historical pause reason")
}

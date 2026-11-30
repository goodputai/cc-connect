package core

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestQueueRestartPersistsResumeAfterOutageAndDeduplicates(t *testing.T) {
	dir := t.TempDir()
	e := newQCEnv(t, dir)
	ctx := context.Background()
	e.c.resumeAfterRestart = true
	id := e.mustEnqueue("outage")
	e.c.step(ctx)
	first := e.c.lookup(id)
	e.advance(queueExecutorGrace + time.Second)
	fallback := e.c.views
	e.c.views = func() map[string]queueView {
		views := fallback()
		view := views[qcLocal]
		view.Reachable = false
		view.UnreachableSince = first.StartedAt
		views[qcLocal] = view
		return views
	}
	e.c.step(ctx)
	if waiting := e.c.lookup(id); waiting.Status != queueStatusQueued || !waiting.CheckRestart || waiting.Executor != nil {
		t.Fatalf("outage result: %+v", waiting)
	}

	after := newQCEnv(t, dir)
	after.clock = e.clock
	after.c.resumeAfterRestart = true
	boot := e.clock.Add(-time.Second)
	fresh := after.c.views
	after.c.views = func() map[string]queueView {
		views := fresh()
		view := views[qcLocal]
		view.ProcessStartedAt = boot
		views[qcLocal] = view
		return views
	}
	after.c.step(ctx)
	queued := after.c.lookup(id)
	if queued.Status != queueStatusQueued || !queued.RestartPending || queued.RestartResumes != 1 || queued.Executor == nil {
		t.Fatalf("restart resume not durably queued: %+v", queued)
	}

	// Reopen the store between queuing the resume and dispatching it.
	reopened := newQCEnv(t, dir)
	reopened.clock = after.clock
	reopened.c.resumeAfterRestart = true
	reopened.c.step(ctx)
	reopened.c.step(ctx)
	if len(reopened.sent) != 1 || reopened.sent[0].ItemID != id ||
		reopened.sent[0].Attempt != "outage:resume:1" ||
		!strings.HasPrefix(reopened.sent[0].Prompt, "从工作树和 run 现场续做") {
		t.Fatalf("wrong resume dispatch: %+v", reopened.sent)
	}
	res, code := reopened.enqueue("outage")
	if code != http.StatusOK || res.ID != id {
		t.Fatalf("original enqueue retried: HTTP %d %+v", code, res)
	}
}

func TestQueueRestartKeepsLateDoneBeforeResumeDispatch(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	e.c.resumeAfterRestart = true
	id := e.mustEnqueue("late")
	e.c.step(ctx)
	first := e.c.lookup(id)
	e.idle(qcProject, qcKey)
	e.advance(2 * time.Second)
	fallback := e.c.views
	e.c.views = func() map[string]queueView {
		views := fallback()
		view := views[qcLocal]
		view.ProcessStartedAt = first.StartedAt.Add(time.Second)
		views[qcLocal] = view
		return views
	}
	e.c.step(ctx)
	if it := e.c.lookup(id); !it.RestartPending {
		t.Fatalf("expected queued resume: %+v", it)
	}
	if code, err := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Tail: "finished before restart", Attempt: first.Attempt, TurnID: first.TurnID}); code != http.StatusOK || err != nil {
		t.Fatalf("late finish: HTTP %d %v", code, err)
	}
	e.c.step(ctx)
	if len(e.sent) != 1 || e.status(id) != queueStatusDone {
		t.Fatalf("terminal report was replayed: %+v", e.sent)
	}
}

func TestQueueRestartRequiresNewerExecutorBoot(t *testing.T) {
	start := time.Now()
	fetch := start.Add(time.Minute)
	it := &queueItem{StartedAt: &start, ExecutionStartedAt: &start, Attempt: "first"}
	view := queueView{Reachable: true, FetchedAt: &fetch, ProcessStartedAt: start.Add(-time.Second)}
	if queueExecutionRestarted(it, view) {
		t.Fatal("missing turn on the same executor process must not resume")
	}
	view.ProcessStartedAt = start.Add(time.Second)
	if !queueExecutionRestarted(it, view) {
		t.Fatal("a fresh executor process should qualify")
	}
	it.StartedAt = nil
	if queueExecutionRestarted(it, view) {
		t.Fatal("an order that never started must not resume")
	}
}

package core

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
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

func TestQueueCompletionRestartsAndRecollects(t *testing.T) {
	for _, scenario := range []string{"online restart", "restart after outage"} {
		t.Run(scenario, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			e.c.resumeAfterRestart = true
			primary := addBatchReadCompletion(t, e, "restart", "原回执")
			peer := addBatchReadCompletion(t, e, "restart-peer", "伴随回执")
			var boot time.Time
			var outage *time.Time
			views := e.c.views
			e.c.views = func() map[string]queueView {
				all := views()
				view := all[qcLocal]
				view.ProcessStartedAt = boot
				if outage != nil {
					view.Reachable = false
					view.UnreachableSince = outage
				}
				all[qcLocal] = view
				return all
			}
			e.c.step(ctx)
			first := e.c.lookup(primary)
			if len(first.CoalescedCompletions) != 1 || first.CoalescedCompletions[0].ID != peer {
				t.Fatalf("initial dispatch had no companion: %+v", first.CoalescedCompletions)
			}
			if scenario == "restart after outage" {
				outage = first.StartedAt
				e.advance(queueExecutorGrace + time.Second)
				e.c.step(ctx)
				wait := e.c.lookup(primary)
				if !wait.CheckRestart || wait.Executor != nil || len(wait.CoalescedCompletions) != 0 || e.status(peer) != queueStatusQueued {
					t.Fatalf("outage lost resume state or companion: %+v", wait)
				}
				outage = nil
			}
			e.advance(2 * time.Second)
			boot = e.clock.Add(-time.Second)
			// A fresh process is visible, but the lane is still busy.
			e.busy(qcProject, qcKey, "")
			e.c.step(ctx)
			queued := e.c.lookup(primary)
			if queued.Status != queueStatusQueued || !queued.RestartPending || queued.RestartResumes != 1 ||
				queued.Executor == nil || len(queued.CoalescedCompletions) != 0 {
				t.Fatalf("completion did not queue restart resume: %+v", queued)
			}
			newPeer := addBatchReadCompletion(t, e, "restart-new", "重启期间收到")
			if _, _, err := e.c.patch(peer, queuePatchRequest{Reason: "updated during restart"}); err != nil {
				t.Fatal(err)
			}
			peerRevision := e.c.lookup(peer).Revision
			e.idle(qcProject, qcKey)
			e.c.step(ctx)
			const prefix = "上次处理回执因服务重启中断，请核对现场后继续处理。\n\n"
			if len(e.sent) != 2 || e.sent[1].ItemID != primary ||
				e.sent[1].Attempt != first.IdempotencyKey+":resume:1" ||
				!strings.HasPrefix(e.sent[1].Prompt, prefix) || !strings.HasPrefix(e.sent[1].DispatchPrompt, prefix) ||
				!strings.Contains(e.sent[1].DispatchPrompt, newPeer+"\n重启期间收到") {
				t.Fatalf("wrong completion resume dispatch: %+v", e.sent)
			}
			refs := e.c.lookup(primary).CoalescedCompletions
			if len(refs) != 2 || refs[0] != (queueCompletionRef{ID: peer, Revision: peerRevision}) || refs[1].ID != newPeer {
				t.Fatalf("re-dispatch did not collect current receipts: %+v", refs)
			}
			e.finish(primary, queueReportDone, "已处理全部回执")
			for _, id := range []string{primary, peer, newPeer} {
				item := e.c.lookup(id)
				if item.Status != queueStatusDone || item.Result != queueResultDelivered {
					t.Fatalf("receipt %s not delivered: %+v", id, item)
				}
			}
			e.c.step(ctx)
			if len(e.sent) != 2 {
				t.Fatalf("companion receipt dispatched again: %+v", e.sent)
			}
			wal, err := os.ReadFile(e.c.eventsPath())
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSpace(string(wal)), "\n")
			var last queueStoreEvent
			if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil || len(last.Changes) != 3 {
				t.Fatalf("resume did not settle all three receipts atomically: %s (%v)", lines[len(lines)-1], err)
			}
		})
	}
}

func TestQueueCompletionRestartLimitHolds(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	e.c.resumeAfterRestart = true
	primary := addBatchReadCompletion(t, e, "restart-limit", "待处理回执")
	var boot time.Time
	views := e.c.views
	e.c.views = func() map[string]queueView {
		all := views()
		view := all[qcLocal]
		view.ProcessStartedAt = boot
		all[qcLocal] = view
		return all
	}
	var notices []string
	e.c.notifyRestartLimit = func(_ queueSource, id string) { notices = append(notices, id) }
	e.c.step(ctx)
	for attempt := 1; attempt <= 2; attempt++ {
		e.advance(2 * time.Second)
		boot = e.clock.Add(-time.Second)
		e.idle(qcProject, qcKey)
		e.c.step(ctx)
		next := e.c.lookup(primary)
		if next.Status != queueStatusQueued || next.RestartResumes != attempt || !next.RestartPending || next.RetryHeld {
			t.Fatalf("resume %d was not scheduled: %+v", attempt, next)
		}
		e.c.step(ctx)
		if e.status(primary) != queueStatusRunning {
			t.Fatalf("resume %d did not dispatch: %+v", attempt, e.sent)
		}
	}
	e.advance(2 * time.Second)
	boot = e.clock.Add(-time.Second)
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	e.c.step(ctx)
	held := e.c.lookup(primary)
	if held.Status != queueStatusQueued || !held.RetryHeld || held.Executor != nil ||
		held.RestartPending || held.RestartResumes != 2 || len(e.sent) != 3 {
		t.Fatalf("third interruption must hold after exactly two resumes: %+v (dispatches %d)", held, len(e.sent))
	}
	if len(notices) != 1 || notices[0] != primary {
		t.Fatalf("restart limit notices = %v, want just %s", notices, primary)
	}
}

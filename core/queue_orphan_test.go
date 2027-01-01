package core

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

const orphanLane = qcProject + "\x00" + qcKey

func orphanFixture(t *testing.T) (*qcEnv, *queueItem, queueStopRequest) {
	t.Helper()
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("timeout")
	e.c.step(t.Context())
	it := e.c.lookup(id)
	last := e.clock
	e.rows[orphanLane] = queueSession{Project: qcProject, SessionKey: qcKey, State: "busy", ItemID: id, Attempt: it.Attempt, TurnID: it.TurnID, LastEventAt: &last}
	e.advance(e.c.turnTimeout)
	return e, it, queueStopRequest{ItemID: id, Attempt: it.Attempt, TurnID: it.TurnID, LastEventAt: last}
}

func TestQueueOrphanTimeoutThenCancel(t *testing.T) {
	e, it, want := orphanFixture(t)
	e.c.step(t.Context())
	got := e.c.lookup(it.ID)
	if got.OrphanStop == nil || got.Attempt != it.Attempt || got.TurnID != it.TurnID || got.Executor == nil || *got.Executor != *it.Executor {
		t.Fatalf("ownership lost: %+v", got)
	}
	if _, _, err := e.c.cancel(it.ID, "cancel timeout"); err != nil {
		t.Fatal(err)
	}
	calls := 0
	e.c.stopTurn = func(_ context.Context, instance string, r queueStopRequest) error {
		calls++
		// Re-enter the center while the RPC runs and read the durable intent.
		if instance != qcLocal || r != want || e.c.lookup(it.ID).Status != queueStatusCancelled {
			t.Fatalf("wrong stop %+v", r)
		}
		replay := newQCEnv(t, e.c.dir)
		if replay.c.lookup(it.ID).OrphanStop == nil {
			t.Fatal("RPC before WAL")
		}
		return nil
	}
	e.c.step(t.Context())
	if calls != 1 || e.c.lookup(it.ID).OrphanStop == nil {
		t.Fatal("202 must not release lane")
	}
	e.advance(time.Second)
	e.idle(qcProject, qcKey)
	e.c.step(t.Context())
	if got := e.c.lookup(it.ID); got.OrphanStop != nil || got.Status != queueStatusCancelled {
		t.Fatal(got)
	}
}

func TestQueueOrphanPreconditions(t *testing.T) {
	for _, field := range []string{"attempt", "turn_id", "last_event_at", "takeover", "halt", "fleet_halt", "stale", "resumed", "finished"} {
		t.Run(field, func(t *testing.T) {
			e, it, r := orphanFixture(t)
			row := e.rows[orphanLane]
			switch field {
			case "attempt":
				r.Attempt = "previous"
			case "turn_id":
				r.TurnID = "previous"
			case "last_event_at":
				r.LastEventAt = r.LastEventAt.Add(time.Second)
			case "takeover":
				r.Takeover = true
			case "halt":
				e.halted[qcKey] = true
			case "fleet_halt":
				row.Halted = true
			case "stale":
				views := e.c.views()
				e.advance(queueHTTPTimeout + time.Second)
				e.c.views = func() map[string]queueView { return views }
			case "resumed":
				now := e.clock
				row.LastEventAt = &now
			case "finished":
				row.Finished = true
			}
			e.rows[orphanLane] = row
			data, _ := json.Marshal(r)
			w := queueCancelHTTP(e.c, http.MethodPost, "/v1/queue/items/"+it.ID+"/orphan-stop", string(data))
			if w.Code != 409 || e.c.lookup(it.ID).OrphanStop != nil {
				t.Fatalf("unexpected HTTP %d", w.Code)
			}
		})
	}
}

func TestQueueOrphanRecheckBeforeRPC(t *testing.T) {
	for _, field := range []string{"attempt", "turn_id", "activity", "finished", "halt"} {
		t.Run(field, func(t *testing.T) {
			e, it, _ := orphanFixture(t)
			e.c.step(t.Context())
			var send func()
			e.c.spawn = func(f func()) { send = f }
			e.c.stopTurn = func(context.Context, string, queueStopRequest) error { t.Fatal("stale request"); return nil }
			e.c.step(t.Context())
			if send == nil {
				t.Fatal("no stop scheduled")
			}
			row := e.rows[orphanLane]
			switch field {
			case "attempt":
				row.Attempt = "new"
			case "turn_id":
				row.TurnID = "new"
			case "activity":
				now := e.clock
				row.LastEventAt = &now
			case "finished":
				row.Finished = true
			case "halt":
				e.halted[qcKey] = true
			}
			e.rows[orphanLane] = row
			send()
			e.c.spawn = func(f func()) { f() }
			e.advance(time.Second)
			e.c.step(t.Context())
			if field == "activity" && !e.c.lookup(it.ID).OrphanStop.LastEventAt.Equal(*it.StartedAt) {
				t.Fatal("rebased watermark")
			}
		})
	}
}

func TestQueueOrphanFinishedAwaitingAck(t *testing.T) {
	e, it, r := orphanFixture(t)
	obs := &queueTurnObservation{lastEventAt: r.LastEventAt, finished: true}
	x := &queueExecutor{items: map[string]*queueExecution{it.ID: {request: queueTurnRequest{ItemID: it.ID, Project: qcProject, SessionKey: qcKey, Attempt: r.Attempt}, start: queueTurnReport{TurnID: r.TurnID}, observation: obs}}}
	row := x.applySessions(qcLocal, []queueSession{e.rows[orphanLane]})[0]
	if !row.Finished || row.Attempt != r.Attempt {
		t.Fatal(row)
	}
	e.rows[orphanLane] = row
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { t.Fatal("stopped completed turn"); return nil }
	e.c.step(t.Context())
	if e.c.lookup(it.ID).OrphanStop != nil || e.status(it.ID) != queueStatusRunning {
		t.Fatal("lost receipt")
	}
	if code, _ := x.stop(t.Context(), r); code != 409 {
		t.Fatal(code)
	}
	if code, err := e.c.report(it.ID, "finished", queueTurnReport{Status: queueReportDone, Tail: "ok", Attempt: r.Attempt, TurnID: r.TurnID}); code != 200 || err != nil {
		t.Fatal(code, err)
	}
	if e.status(it.ID) != queueStatusDone {
		t.Fatal("completion not accepted")
	}
}

func TestQueueOrphanReplay(t *testing.T) {
	e, it, r := orphanFixture(t)
	e.c.step(t.Context())
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { return context.DeadlineExceeded }
	e.c.step(t.Context())
	replay := newQCEnv(t, e.c.dir)
	replay.clock = e.clock.Add(time.Second)
	row := e.rows[orphanLane]
	row.TurnID, row.Attempt = "new-turn", "new-attempt"
	replay.rows[orphanLane] = row
	replay.c.stopTurn = func(context.Context, string, queueStopRequest) error { t.Fatal("stopped replacement"); return nil }
	if replay.c.lookup(it.ID).OrphanStop == nil {
		t.Fatal("lost WAL intent")
	}
	replay.c.step(t.Context())
	if replay.c.lookup(it.ID).OrphanStop != nil || replay.rows[orphanLane].TurnID == r.TurnID {
		t.Fatal("did not reconcile replacement")
	}
}

func TestQueueOrphanSideSession(t *testing.T) {
	e, it, want := orphanFixture(t)
	side := func(r *queueEnqueueRequest) { r.NewSession = true }
	e.advance(-time.Second)
	if _, code := e.enqueue("normal", side); code != 409 {
		t.Fatal(code)
	}
	e.advance(time.Second)
	// Pre-fix failedItem dropped the binding, retaining the original tuple.
	if !e.c.persistFailureLocked(it, "timed_out") {
		t.Fatal("fixture")
	}
	id := e.mustEnqueue("side", side)
	if _, code := e.enqueue("duplicate", side); code != 409 {
		t.Fatal(code)
	}
	calls := 0
	e.c.stopTurn = func(_ context.Context, _ string, r queueStopRequest) error {
		calls++
		if r != want {
			t.Fatal(r)
		}
		return nil
	}
	e.c.step(t.Context())
	if calls != 1 || e.status(id) != queueStatusQueued || len(e.sent) != 1 {
		t.Fatal("side session bypassed lock")
	}
	e.advance(time.Second)
	e.idle(qcProject, qcKey)
	e.c.step(t.Context())
	e.c.step(t.Context())
	if len(e.sent) != 2 || !e.sent[1].NewSession || e.sent[1].ItemID != id {
		t.Fatal("side not dispatched")
	}
}

func TestQueueOrphanLaneIsolation(t *testing.T) {
	e, it, want := orphanFixture(t)
	e.c.step(t.Context())
	other := e.mustEnqueue("parallel", func(r *queueEnqueueRequest) { r.SessionKey = qcSrcKey })
	e.c.stopTurn = func(_ context.Context, instance string, r queueStopRequest) error {
		if instance != qcLocal || r != want || e.status(other) != queueStatusRunning {
			t.Fatal("unrelated lane affected")
		}
		return nil
	}
	e.c.step(t.Context())
	if e.status(other) != queueStatusRunning || e.status(it.ID) != queueStatusRunning {
		t.Fatal("unexpected state")
	}
	e.finish(other, "done", "ok")
	if e.status(other) != queueStatusDone {
		t.Fatal("unrelated receipt lost")
	}
}

func TestQueueOrphanLegacyCancelled(t *testing.T) {
	e, it, r := orphanFixture(t)
	e.c.markCancelled(it, "legacy")
	it.Attempt, it.TurnID = "", ""
	if err := e.c.commitLocked("old cancel", it); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(r)
	w := queueCancelHTTP(e.c, http.MethodPost, "/v1/queue/items/"+it.ID+"/orphan-stop", string(data))
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body.String())
	}
	calls := 0
	e.c.stopTurn = func(_ context.Context, _ string, got queueStopRequest) error {
		calls++
		if got != r {
			t.Fatal(got)
		}
		return nil
	}
	e.c.step(t.Context())
	row := e.rows[orphanLane]
	row.StopStarted = true
	e.rows[orphanLane] = row
	e.c.step(t.Context())
	if calls != 1 || e.c.lookup(it.ID).OrphanStop == nil {
		t.Fatal("stop repeated or released")
	}
}

func TestQueueOrphanMutationGuards(t *testing.T) {
	e, it, _ := orphanFixture(t)
	if _, code := e.enqueue("invalid", func(r *queueEnqueueRequest) { r.NewSession = true; r.Follows = "missing" }); code != 404 || e.c.lookup(it.ID).OrphanStop != nil {
		t.Fatalf("rejected order triggered stop: %d", code)
	}
	e.halted[qcKey] = true
	if _, code, _ := e.c.cancel(it.ID, "cancel"); code != 409 {
		t.Fatal(code)
	}
	e.halted[qcKey] = false
	if _, code, _ := e.c.patch(it.ID, queuePatchRequest{State: queueStatusQueued}); code != 409 {
		t.Fatal(code)
	}
	e.c.step(t.Context())
	replacement := e.mustEnqueue("replacement")
	m := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "take", Prompt: "replacement", Kind: queueAppendTakeover, SupersededBy: replacement, Source: w6Source()}}
	if _, code, _ := e.c.appendOrder(t.Context(), it.ID, m); code != 409 || e.c.lookup(it.ID).SupersededBy != "" {
		t.Fatal("takeover bypassed pending stop")
	}
}

func TestQueueOrphanLateDone(t *testing.T) {
	e, it, r := orphanFixture(t)
	if !e.c.persistFailureLocked(it, "lost-finish") {
		t.Fatal("fixture")
	}
	if _, code, _ := e.c.orphanStop(it.ID, r); code != 202 {
		t.Fatal(code)
	}
	if code, _ := e.c.report(it.ID, "finished", queueTurnReport{Attempt: r.Attempt, TurnID: r.TurnID, Status: queueReportDone, Tail: "completed"}); code != 200 || e.status(it.ID) != queueStatusDone {
		t.Fatal("late receipt lost")
	}
}

func TestQueueOrphanExecutorStop(t *testing.T) {
	e, _, _, agent, reports, x := queueCancelExecutorHarness(t)
	e.clock = time.Now()
	id := e.mustEnqueue("orphan", cancelFixtureItem)
	e.c.step(t.Context())
	tfNext(t, agent, "orphan")
	start := awaitQueueCancelReport(t, reports, id, "started")
	e.advance(e.c.turnTimeout + time.Minute)
	old := e.c.views
	e.c.views = func() map[string]queueView {
		v := old()
		view := v[qcLocal]
		view.Sessions = x.applySessions(qcLocal, view.Sessions)
		v[qcLocal] = view
		return v
	}
	e.c.step(t.Context())
	if e.c.lookup(id).OrphanStop == nil {
		t.Fatal("no stop intent")
	}
	if _, code, _ := e.c.cancel(id, "cancel"); code != 200 {
		t.Fatal(code)
	}
	e.c.step(t.Context())
	end := awaitQueueCancelReport(t, reports, id, "finished")
	if end.TurnID != start.TurnID || end.Attempt != start.Attempt || e.status(id) != queueStatusCancelled || e.c.lookup(id).OrphanStop != nil {
		t.Fatal("wrong receipt")
	}
}

func TestQueueOrphanDetachedCancelOffline(t *testing.T) {
	e, it, want := orphanFixture(t)
	if !e.c.persistFailureLocked(it, "timed_out") {
		t.Fatal("fixture")
	}
	e.reach = false
	got, code, _ := e.c.cancel(it.ID, "cancel offline")
	if code != 200 || got.Attempt != want.Attempt || got.TurnID != want.TurnID || got.CancelStopPending {
		t.Fatal("lost binding or forced takeover")
	}
	e.reach = true
	e.mustEnqueue("side", func(r *queueEnqueueRequest) { r.NewSession = true })
	calls := 0
	e.c.stopTurn = func(_ context.Context, _ string, got queueStopRequest) error {
		calls++
		if got != want {
			t.Fatal(got)
		}
		return nil
	}
	e.c.step(t.Context())
	if calls != 1 {
		t.Fatalf("stops=%d", calls)
	}
}

func TestQueueOrphanRenewalAfterReplay(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		name := "quiet"
		if explicit {
			name = "explicit"
		}
		t.Run(name, func(t *testing.T) {
			e, it, r := orphanFixture(t)
			side := e.mustEnqueue("wait", func(x *queueEnqueueRequest) { x.NewSession = true })
			e.advance(time.Second)
			t1 := e.clock
			row := e.rows[orphanLane]
			row.LastEventAt = &t1
			replay := newQCEnv(t, e.c.dir)
			replay.clock = t1
			replay.rows[orphanLane] = row
			calls := 0
			replay.c.stopTurn = func(_ context.Context, _ string, got queueStopRequest) error {
				calls++
				if !got.LastEventAt.Equal(t1) || got.Takeover || got.Attempt != r.Attempt || got.TurnID != r.TurnID {
					t.Fatal(got)
				}
				return nil
			}
			replay.c.step(t.Context())
			if _, code, _ := replay.c.orphanStop(it.ID, r); code != 409 {
				t.Fatal("replayed old stop", code)
			}
			if explicit {
				r.LastEventAt = t1
				if _, code, _ := replay.c.orphanStop(it.ID, r); code != 202 {
					t.Fatal("fresh evidence rejected", code)
				}
			} else {
				replay.advance(replay.c.stopAfter - time.Second)
				replay.c.step(t.Context())
				if got := replay.c.lookup(it.ID).OrphanStop; got == nil || !got.LastEventAt.Equal(r.LastEventAt) {
					t.Fatal("old stop rebased", got)
				}
				replay.advance(time.Second)
				replay.c.step(t.Context())
			}
			if got := replay.c.lookup(it.ID).OrphanStop; calls != 0 || got == nil || !got.LastEventAt.Equal(t1) {
				t.Fatal("missing separate WAL decision", got, calls)
			}
			replay.c.step(t.Context())
			if calls != 1 || len(replay.sent) != 0 {
				t.Fatal(calls, replay.sent)
			}
			replay.advance(time.Second)
			replay.idle(qcProject, qcKey)
			replay.c.step(t.Context())
			replay.c.step(t.Context())
			if replay.status(side) != queueStatusRunning || len(replay.sent) != 1 {
				t.Fatal("side remains stuck")
			}
		})
	}
}

func TestQueueOrphanDeadlineBeforeScheduler(t *testing.T) {
	e, it, _ := orphanFixture(t)
	replacement := e.mustEnqueue("replacement")
	e.halted[qcKey] = true
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { t.Fatal("forced stop across halt"); return nil }
	m := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "take", Prompt: "replacement", Kind: queueAppendTakeover, SupersededBy: replacement, Source: w6Source()}}
	if _, code, _ := e.c.appendOrder(t.Context(), it.ID, m); code != 409 || e.c.lookup(it.ID).SupersededBy != "" {
		t.Fatal("deadline race", code)
	}
}

func TestQueueOrphanDetachedOwnership(t *testing.T) {
	for _, name := range []string{"reassign", "other", "prompt", "cancel-edit", "late", "cron"} {
		t.Run(name, func(t *testing.T) {
			e, it, r := orphanFixture(t)
			if !e.c.persistFailureLocked(it, "timed_out: no finished report within 1h0m0s") {
				t.Fatal("fixture")
			}
			switch name {
			case "late":
				if _, code, _ := e.c.orphanStop(it.ID, r); code != 202 {
					t.Fatal(code)
				}
				body := queueTurnReport{Attempt: r.Attempt, TurnID: r.TurnID, Status: queueReportDone, Tail: "late"}
				for range 2 {
					if code, err := e.c.report(it.ID, "finished", body); code != 200 || err != nil {
						t.Fatal(code, err)
					}
				}
				if got := e.c.lookup(it.ID); got.Status != queueStatusDone || got.Tail != "late" || got.OrphanStop != nil {
					t.Fatal("lost late receipt", got.Status, got.Tail)
				}
			case "cron":
				side := e.mustEnqueue("cron:orphan:20261229T1200", func(x *queueEnqueueRequest) { x.NewSession = true })
				count := 0
				e.c.stopTurn = func(_ context.Context, _ string, got queueStopRequest) error {
					if got != r {
						t.Fatal(got)
					}
					count++
					return nil
				}
				e.c.step(t.Context())
				e.c.step(t.Context())
				if count != 1 || e.status(side) != queueStatusQueued {
					t.Fatal("cron recovery", count)
				}
				e.advance(time.Second)
				e.idle(qcProject, qcKey)
				e.c.step(t.Context())
				e.c.step(t.Context())
				if e.status(side) != queueStatusRunning || len(e.sent) != 2 {
					t.Fatal("no cron handoff")
				}
			default:
				var p queuePatchRequest
				if name == "prompt" || name == "cancel-edit" {
					s := "new work"
					p.Prompt = &s
					if name == "cancel-edit" {
						p.State = queueStatusCancelled
						p.Reason = "cancel"
					}
				} else {
					dst := *it.Executor
					if name == "other" {
						dst.SessionKey = qcSrcKey
					}
					p.Executor, _ = json.Marshal(dst)
				}
				if _, code, _ := e.c.patch(it.ID, p); code != 409 || e.c.lookup(it.ID).Attempt != r.Attempt {
					t.Fatal("lost ownership", code)
				}
			}
		})
	}
}

func TestQueueOrphanRetiresFailedStall(t *testing.T) {
	e, it, r := orphanFixture(t)
	e.advance(-e.c.turnTimeout + e.c.stopAfter + time.Minute)
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { return context.DeadlineExceeded }
	e.c.step(t.Context())
	if got := e.c.lookup(it.ID); !got.StopFailed || got.StopRequestedAt == nil {
		t.Fatal("missing prior stall failure")
	}
	e.advance(e.c.turnTimeout - e.c.stopAfter)
	side := e.mustEnqueue("side", func(x *queueEnqueueRequest) { x.NewSession = true })
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { return nil }
	e.c.step(t.Context())
	if code, err := e.c.report(it.ID, "finished", queueTurnReport{Attempt: r.Attempt, TurnID: r.TurnID, Status: queueReportFailed, Reason: "interrupted"}); code != 200 || err != nil {
		t.Fatal(code, err)
	}
	e.idle(qcProject, qcKey)
	e.c.step(t.Context())
	if got := e.c.lookup(it.ID); got.Executor != nil || got.OrphanStop != nil || e.status(side) != queueStatusRunning {
		t.Fatal("stale automatic retry", got.Status, e.status(side))
	}
}

func TestQueueOrphanLogicalTakeoverAfterExit(t *testing.T) {
	e, it, _ := orphanFixture(t)
	e.c.step(t.Context())
	replacement := e.mustEnqueue("replacement")
	m := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "take", Prompt: "replacement", Kind: queueAppendTakeover, SupersededBy: replacement, Source: w6Source()}}
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { t.Fatal("unexpected stop"); return nil }
	if _, code, _ := e.c.appendOrder(t.Context(), it.ID, m); code != 409 {
		t.Fatal("live", code)
	}
	e.advance(time.Second)
	e.idle(qcProject, qcKey)
	e.c.step(t.Context())
	if _, code, err := e.c.appendOrder(t.Context(), it.ID, m); code != 200 || e.c.lookup(it.ID).SupersededBy != replacement {
		t.Fatal("exited", code, err)
	}
}

func TestQueueOrphanDependencyCancellation(t *testing.T) {
	for _, when := range []string{"before", "after"} {
		t.Run(when, func(t *testing.T) {
			e, it, r := orphanFixture(t)
			if !e.c.persistFailureLocked(it, "timed_out") {
				t.Fatal("fixture")
			}
			dep := e.mustEnqueue("dependency")
			waits, _ := json.Marshal([]string{dep})
			if _, code, err := e.c.patch(it.ID, queuePatchRequest{WaitsOn: waits}); code != 200 {
				t.Fatal(code, err)
			}
			cancel := func() {
				if _, code, err := e.c.cancel(dep, "withdraw"); code != 200 {
					t.Fatal(code, err)
				}
			}
			if when == "before" {
				cancel()
			}
			if _, code, err := e.c.orphanStop(it.ID, r); code != 202 {
				t.Fatal("lost identity", code, err)
			}
			if when == "after" {
				cancel()
			}
			if code, err := e.c.report(it.ID, "finished", queueTurnReport{Attempt: r.Attempt, TurnID: r.TurnID, Status: queueReportDone, Tail: "late"}); code != 200 || e.status(it.ID) != queueStatusDone {
				t.Fatal("lost result", code, err)
			}
		})
	}
}

func TestQueueOrphanHaltedFallbackSide(t *testing.T) {
	e, it, _ := orphanFixture(t)
	if !e.c.persistFailureLocked(it, "timed_out") {
		t.Fatal("fixture")
	}
	id := e.mustEnqueue("cron:side:20261229T1200", func(r *queueEnqueueRequest) {
		r.NewSession = true
		r.SessionKey = "missing-primary"
		r.FallbackExecutors = []queueSource{*it.Executor}
	})
	if e.c.lookup(id).lane() != it.lane() {
		t.Fatal("did not select backup")
	}
	e.halted["missing-primary"] = true
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { t.Fatal("forbidden stop"); return nil }
	e.c.step(t.Context())
	e.c.step(t.Context())
	if e.c.lookup(it.ID).OrphanStop != nil {
		t.Fatal("halted primary triggered recovery")
	}
	e.halted["missing-primary"] = false
	e.c.step(t.Context())
	if e.c.lookup(it.ID).OrphanStop == nil {
		t.Fatal("eligible side order did not recover")
	}
}

func TestQueueOrphanBusyCronPrefix(t *testing.T) {
	e, it, _ := orphanFixture(t)
	if !e.c.persistFailureLocked(it, "timed_out") {
		t.Fatal("fixture")
	}
	active := e.mustEnqueue("cron:parallel:20261229T1200", func(r *queueEnqueueRequest) { r.SessionKey = qcSrcKey })
	e.c.step(t.Context())
	if e.status(active) != queueStatusRunning {
		t.Fatal("no running cron")
	}
	e.mustEnqueue("cron:parallel:20261229T1201", func(r *queueEnqueueRequest) { r.NewSession = true })
	e.c.step(t.Context())
	if e.c.lookup(it.ID).OrphanStop != nil {
		t.Fatal("excluded cron caused a stop")
	}
	e.finish(active, queueReportDone, "done")
	e.c.step(t.Context())
	if e.c.lookup(it.ID).OrphanStop == nil {
		t.Fatal("free prefix did not allow recovery")
	}
}

func TestQueueOrphanConfirmedFailureAllowsOfflineRecovery(t *testing.T) {
	for _, mode := range []string{"manual", "reassign", "detached", "legacy", "absent"} {
		t.Run(mode, func(t *testing.T) {
			e, it, r := orphanFixture(t)
			switch mode {
			case "legacy":
				if !e.c.persistFailureLocked(it, "quota exhausted") {
					t.Fatal("legacy fixture")
				}
			case "absent":
				e.c.step(t.Context())
				e.advance(time.Second)
				e.idle(qcProject, qcKey)
				e.c.step(t.Context())
			default:
				if mode == "detached" {
					if !e.c.persistFailureLocked(it, "timed_out") {
						t.Fatal("fixture")
					}
					if _, code, err := e.c.orphanStop(it.ID, r); code != 202 {
						t.Fatal(code, err)
					}
				} else {
					e.advance(-e.c.turnTimeout + time.Minute)
				}
				if code, err := e.c.report(it.ID, "finished", queueTurnReport{Attempt: r.Attempt, TurnID: r.TurnID, Status: queueReportFailed, Reason: "quota exhausted"}); code != 200 || err != nil {
					t.Fatal(code, err)
				}
			}
			replay := newQCEnv(t, e.c.dir)
			replay.clock = e.clock
			replay.c.views = func() map[string]queueView {
				return map[string]queueView{"backup": {Known: true, Reachable: true, FetchedAt: &replay.clock, Sessions: []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}}}}
			}
			patch := queuePatchRequest{State: queueStatusRunning}
			if mode == "reassign" {
				patch = queuePatchRequest{Executor: mustRawJSON(t, queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey})}
			}
			if _, code, err := replay.c.patch(it.ID, patch); code != 200 {
				t.Fatal("terminal owner blocked recovery", code, err)
			}
		})
	}
}

func TestQueueOrphanUnconfirmedOfflineKeepsOwner(t *testing.T) {
	e, it, _ := orphanFixture(t)
	if !e.c.persistFailureLocked(it, "timed_out") {
		t.Fatal("fixture")
	}
	dep := e.mustEnqueue("dependency")
	if _, code, err := e.c.patch(it.ID, queuePatchRequest{WaitsOn: mustRawJSON(t, []string{dep})}); code != 200 {
		t.Fatal(code, err)
	}
	if _, code, err := e.c.cancel(dep, "withdraw"); code != 200 {
		t.Fatal(code, err)
	}
	e.reach = false
	if _, code, _ := e.c.patch(it.ID, queuePatchRequest{State: queueStatusRunning}); code != 409 {
		t.Fatal("unresolved owner", code)
	}
}

func TestQueueOrphanFailedAfterDisconnect(t *testing.T) {
	for _, mode := range []string{"unreachable", "unknown", "timeout", "observed exit"} {
		t.Run(mode, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			e.c.resumeAfterRestart = true
			start := e.c.startTurn
			e.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
				r, status, err := start(ctx, instance, req)
				r.StartedAt = e.clock.Add(-time.Second)
				return r, status, err
			}
			id := e.mustEnqueue("offline", withWake)
			e.c.step(t.Context())
			it := e.c.lookup(id)
			e.advance(e.c.turnTimeout)
			switch mode {
			case "unreachable":
				e.c.views = func() map[string]queueView {
					return map[string]queueView{qcLocal: {Known: true, UnreachableSince: it.StartedAt}}
				}
			case "unknown":
				e.c.views = func() map[string]queueView { return map[string]queueView{} }
			case "observed exit":
				e.idle(qcProject, qcKey)
			}
			e.c.step(t.Context())
			lost := e.c.lookup(id)
			if !detachedTurn(lost) || lost.OrphanStop != nil || lost.CheckRestart != (mode == "unreachable") || it.ExecutionStartedAt == nil {
				t.Fatal("expected detached turn", lost)
			}
			if mode != "observed exit" {
				report := func(body queueTurnReport) {
					t.Helper()
					if code, err := e.c.report(id, "finished", body); code != 200 || err != nil {
						t.Fatal(code, err)
					}
				}
				body := queueTurnReport{Attempt: it.Attempt, TurnID: it.TurnID, StartedAt: it.ExecutionStartedAt.UTC(), Status: queueReportFailed, Reason: "quota exhausted"}
				for _, field := range []string{"attempt", "turn", "no time", "time", "empty done"} {
					bad := body
					switch field {
					case "attempt":
						bad.Attempt = "old"
					case "turn":
						bad.TurnID = "old"
					case "no time":
						bad.StartedAt = time.Time{}
					case "time":
						bad.StartedAt = bad.StartedAt.Add(time.Second)
					case "empty done":
						bad.Status = queueReportDone
					}
					report(bad)
					if e.c.lookup(id).Revision != lost.Revision {
						t.Fatal("weak evidence retired ownership", field)
					}
				}
				report(body)
				report(body)
			}
			replay := newQCEnv(t, e.c.dir)
			replay.clock = e.clock
			replay.c.views = func() map[string]queueView {
				return map[string]queueView{"backup": {Known: true, Reachable: true, FetchedAt: &replay.clock, Sessions: []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}}}}
			}
			got := replay.c.lookup(id)
			patch := queuePatchRequest{Executor: mustRawJSON(t, queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey})}
			if _, code, err := replay.c.patch(id, patch); code != 200 {
				t.Fatal("old turn still blocks recovery", code, err)
			}
			if got.Status != queueStatusQueued || got.CheckRestart || len(replay.completions()) != 1 {
				t.Fatal("unexpected wake or restart", got)
			}
			if mode != "observed exit" && (got.Revision != lost.Revision+1 || got.Attempt != "" || got.TurnID != "") {
				t.Fatal("failed turn not retired exactly once", got)
			}
		})
	}
}

func TestQueueOrphanRetiresStallBeforeIntent(t *testing.T) {
	for _, poll := range []bool{false, true} {
		e, it, r := orphanFixture(t)
		e.advance(-e.c.turnTimeout + e.c.stopAfter + time.Minute)
		e.c.stopTurn = func(context.Context, string, queueStopRequest) error { return context.DeadlineExceeded }
		e.c.step(t.Context())
		if !e.c.lookup(it.ID).StopFailed {
			t.Fatal("missing stall failure")
		}
		e.advance(e.c.turnTimeout - e.c.stopAfter)
		if poll {
			row := e.rows[orphanLane]
			row.Finished = true
			e.rows[orphanLane] = row
			e.c.step(t.Context())
		}
		if e.c.lookup(it.ID).OrphanStop != nil {
			t.Fatal("missing pre-intent window")
		}
		if code, err := e.c.report(it.ID, "finished", queueTurnReport{Attempt: r.Attempt, TurnID: r.TurnID, Status: queueReportFailed, Reason: "agent exited"}); code != 200 || err != nil {
			t.Fatal(code, err)
		}
		e.idle(qcProject, qcKey)
		e.c.step(t.Context())
		if got := e.c.lookup(it.ID); got.Executor != nil || got.Attempts != 0 || got.Status != queueStatusQueued || len(e.sent) != 1 {
			t.Errorf("poll=%v old stall retried a timed-out turn, attempts=%d sends=%d", poll, got.Attempts, len(e.sent))
		}
	}
}

func TestQueueOrphanPatchAtDisconnectDeadline(t *testing.T) {
	for _, stepFirst := range []bool{false, true} {
		for _, known := range []bool{false, true} {
			e, it, _ := orphanFixture(t)
			since := e.clock.Add(-queueExecutorGrace)
			e.c.views = func() map[string]queueView {
				views := map[string]queueView{"backup": {Known: true, Reachable: true, FetchedAt: &e.clock, Sessions: []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}}}}
				if known {
					views[qcLocal] = queueView{Known: true, UnreachableSince: &since}
				}
				return views
			}
			if stepFirst {
				e.c.step(t.Context())
			}
			patch := queuePatchRequest{State: queueStatusQueued, Executor: mustRawJSON(t, queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey})}
			_, code, _ := e.c.patch(it.ID, patch)
			e.c.step(t.Context())
			got := e.c.lookup(it.ID)
			if code != 409 || got.TurnID != it.TurnID || got.Attempt != it.Attempt || got.Instance != it.Instance || len(e.sent) != 1 {
				t.Errorf("step first=%v known=%v PATCH=%d sends=%d", stepFirst, known, code, len(e.sent))
			}
		}
	}
}

func TestQueueOrphanExitAfterDetachSurvivesRetirement(t *testing.T) {
	for _, reason := range []string{"timed_out", "lost-finish: executor unreachable"} {
		t.Run(reason, func(t *testing.T) {
			e, it, _ := orphanFixture(t)
			e.c.resumeAfterRestart = true
			if !e.c.failRunningLocked(it, e.c.views(), reason) {
				t.Fatal("detach")
			}
			e.idle(qcProject, qcKey)
			e.advance(time.Second)
			boot := it.StartedAt.Add(-time.Hour)
			prev := e.c.views
			e.c.views = func() map[string]queueView {
				views := prev()
				v := views[qcLocal]
				v.ProcessStartedAt = boot
				views[qcLocal] = v
				return views
			}
			e.c.step(t.Context())
			observed := e.c.lookup(it.ID)
			e.c.step(t.Context())
			replay := newQCEnv(t, e.c.dir)
			replay.clock = e.clock
			replay.c.views = func() map[string]queueView { return map[string]queueView{} }
			if got := replay.c.lookup(it.ID); got.Revision != observed.Revision || got.TurnID != it.TurnID || got.Attempt != it.Attempt || got.CheckRestart {
				t.Fatal("exit lost receipt identity or repeated on every poll")
			}
			replacement := "changed work"
			if _, code, err := replay.c.patch(it.ID, queuePatchRequest{Prompt: &replacement}); code != 200 {
				t.Fatal("exit forgotten", code, err)
			}
			if _, err := replay.c.report(it.ID, "finished", queueTurnReport{Attempt: it.Attempt, TurnID: it.TurnID, Status: queueReportDone, Tail: "late"}); err != nil || replay.status(it.ID) != queueStatusQueued {
				t.Fatal("old result settled replacement", err)
			}
		})
	}
}

func TestQueueOrphanRestartKeepsReceiptIdentity(t *testing.T) {
	e, it, _ := orphanFixture(t)
	e.c.resumeAfterRestart = true
	e.c.step(t.Context())
	e.advance(time.Second)
	e.idle(qcProject, qcKey)
	old := e.c.views
	e.c.views = func() map[string]queueView {
		views := old()
		v := views[qcLocal]
		v.ProcessStartedAt = it.StartedAt.Add(time.Second)
		views[qcLocal] = v
		return views
	}
	e.c.step(t.Context())
	if !e.c.lookup(it.ID).RestartPending {
		t.Fatal("restart not detected")
	}
	body := queueTurnReport{Attempt: it.Attempt, TurnID: "wrong", Status: queueReportDone, Tail: "late"}
	e.c.report(it.ID, "finished", body)
	if !e.c.lookup(it.ID).RestartPending {
		t.Fatal("foreign receipt completed pending restart")
	}
	body.TurnID = it.TurnID
	e.c.report(it.ID, "finished", body)
	e.c.step(t.Context())
	if e.status(it.ID) != queueStatusDone || len(e.sent) != 1 {
		t.Fatal("exact receipt lost or replayed")
	}
}

func TestQueueOrphanDeadlineDisablesOfflineFailover(t *testing.T) {
	for _, removed := range []bool{false, true} {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:deadline:20261212T0020"))
		if code != 201 || err != nil {
			t.Fatal(code, err)
		}
		e.c.step(t.Context())
		orig := e.c.lookup(res.ID)
		e.advance(e.c.turnTimeout - queueExecutorGrace)
		e.setReachable(orig.Instance, false)
		if removed {
			delete(e.nodes, orig.Instance)
		}
		e.advance(queueExecutorGrace)
		e.c.step(t.Context())
		e.c.step(t.Context())
		got := e.c.lookup(res.ID)
		if sent := e.sentInstances(); len(sent) != 1 || got.Instance != orig.Instance || got.TurnID != orig.TurnID || got.Attempt != orig.Attempt {
			t.Errorf("removed=%v offline timeout dispatched another turn %v", removed, sent)
		}
	}
}

func TestQueueOrphanManualResolutionBeforeDeadline(t *testing.T) {
	for _, first := range []bool{false, true} {
		e, it, _ := orphanFixture(t)
		e.advance(-e.c.turnTimeout + queueExecutorGrace + time.Second)
		e.c.views = func() map[string]queueView {
			return map[string]queueView{qcLocal: {Known: true, UnreachableSince: it.StartedAt}}
		}
		if first {
			e.c.step(t.Context())
		}
		if _, code, err := e.c.patch(it.ID, queuePatchRequest{State: queueStatusDone, Reason: "retired instance"}); code != 200 || err != nil {
			t.Errorf("scheduler first=%v: %d %v", first, code, err)
		}
	}
}

func TestQueueOrphanRestartReplacementRejectsLateResult(t *testing.T) {
	for _, mode := range []string{"prompt", "unassign", "assign"} {
		t.Run(mode, func(t *testing.T) {
			e, it, _ := orphanFixture(t)
			e.c.resumeAfterRestart = true
			e.c.step(t.Context())
			e.advance(time.Second)
			e.idle(qcProject, qcKey)
			old := e.c.views
			e.c.views = func() map[string]queueView {
				views := old()
				v := views[qcLocal]
				v.ProcessStartedAt = it.StartedAt.Add(time.Second)
				views[qcLocal] = v
				return views
			}
			e.c.step(t.Context())
			if !e.c.lookup(it.ID).RestartPending {
				t.Fatal("restart not detected")
			}
			prompt := "new job"
			p := queuePatchRequest{Prompt: &prompt}
			if mode == "unassign" {
				p = queuePatchRequest{Executor: json.RawMessage("null")}
			}
			if mode == "assign" {
				p = queuePatchRequest{Executor: mustRawJSON(t, queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey})}
			}
			got, code, err := e.c.patch(it.ID, p)
			if code != 200 || err != nil {
				t.Fatal(code, err)
			}
			body := queueTurnReport{Attempt: it.Attempt, TurnID: it.TurnID, Status: queueReportDone, Tail: "stale"}
			e.c.report(it.ID, "finished", body)
			if after := e.c.lookup(it.ID); after.Revision != got.Revision || after.Status != queueStatusQueued || after.RestartPending || after.Attempt != "" || after.TurnID != "" {
				t.Fatal("old credentials survived replacement", after.Status)
			}
		})
	}
}

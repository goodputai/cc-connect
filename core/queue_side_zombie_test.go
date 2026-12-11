package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestQueueNewSessionRejectsBusyLaneAndAllowsIdleAndCron(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()

	mux := http.NewServeMux()
	e.c.register(mux)

	postEnqueue := func(req queueEnqueueRequest) (int, map[string]any) {
		t.Helper()
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/queue/items", bytes.NewReader(raw)))
		var out map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &out)
		return rr.Code, out
	}

	// Start a normal order on the primary lane so the lane is actively running.
	running := e.mustEnqueue("long-running-turn")
	e.c.step(ctx)
	if e.status(running) != queueStatusRunning {
		t.Fatalf("running item state = %s, want 进行中", e.status(running))
	}

	// Negative control 1: --side-session (NewSession=true) on busy lane must fail-fast with 409 session_busy.
	code, body := postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-busy-running",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session while busy",
		NewSession:     true,
	})
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy {
		t.Fatalf("new_session on running lane = HTTP %d %v, want 409 %s", code, body, queueCodeSessionBusy)
	}
	if _, ok := e.c.keys["side-busy-running"]; ok {
		t.Fatalf("rejected new_session item must not be persisted")
	}

	// Positive control 1: cron new-per-run job is exempt and still queues behind the running turn.
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "cron:patrol-1:20261211T1800",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "scheduled patrol",
		NewSession:     true,
	})
	if code != http.StatusCreated {
		t.Fatalf("cron new_session on running lane = HTTP %d %v, want 201", code, body)
	}

	// Negative control 2: unassigned NewSession item cannot bypass via PATCH executor onto busy lane.
	unassigned := e.mustEnqueue("unassigned-side", func(r *queueEnqueueRequest) {
		r.Executor = nil
		r.Instance, r.Project, r.SessionKey = "", "", ""
		r.Title = "unassigned side session"
		r.NewSession = true
	})
	execRaw, _ := json.Marshal(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
	if _, pCode, pErr := e.c.patch(unassigned, queuePatchRequest{Executor: execRaw}); pCode != http.StatusConflict || !errors.Is(pErr, errQueueSessionBusy) {
		t.Fatalf("patch executor onto busy lane = HTTP %d %v, want 409 errQueueSessionBusy", pCode, pErr)
	}
	if got := e.c.lookup(unassigned); got.Executor != nil {
		t.Fatalf("rejected patch must leave executor nil, got %+v", got.Executor)
	}

	// Positive control 2: another idle session_key on the same instance/project is NOT blocked.
	const otherKey = "fixture:other:session"
	e.rows[qcProject+"\x00"+otherKey] = queueSession{Project: qcProject, SessionKey: otherKey, State: "idle"}
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-other-idle-lane",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: otherKey},
		Prompt:         "side session on separate idle lane",
		NewSession:     true,
	})
	if code != http.StatusCreated {
		t.Fatalf("new_session on separate idle lane = HTTP %d %v, want 201", code, body)
	}

	// Complete the running turn and cancel the cron job so the primary lane becomes idle.
	if _, err := e.c.report(running, "finished", queueTurnReport{Status: queueReportDone, Tail: "done"}); err != nil {
		t.Fatal(err)
	}
	if cronID, _ := body["id"].(string); cronID != "" {
		_ = cronID
	}

	// Negative control 3: executor reports human busy (no queue item running) -> 409 session_busy.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "busy", TurnSource: "human",
	}
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-human-busy",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session during human turn",
		NewSession:     true,
	})
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy {
		t.Fatalf("new_session on human-busy lane = HTTP %d %v, want 409 %s", code, body, queueCodeSessionBusy)
	}

	// Negative control 4: executor reports starting -> 409 session_busy.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "starting",
	}
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-starting-busy",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session during starting",
		NewSession:     true,
	})
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy {
		t.Fatalf("new_session on starting lane = HTTP %d %v, want 409 %s", code, body, queueCodeSessionBusy)
	}

	// Positive control 3: lane returns to idle -> NewSession enqueues (201) and dispatches cleanly,
	// and idempotent retry while it is running returns 200 OK instead of 409.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "idle",
	}
	// Cancel queued cron order so our new_session item dispatches immediately.
	if cronID := e.c.keys["cron:patrol-1:20261211T1800"]; cronID != "" {
		if _, cCode, err := e.c.cancel(cronID, "clear lane"); cCode != http.StatusOK || err != nil {
			t.Fatalf("cancel cron = HTTP %d %v", cCode, err)
		}
	}
	idleReq := queueEnqueueRequest{
		IdempotencyKey: "side-idle-ok",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session on idle lane",
		NewSession:     true,
	}
	code, body = postEnqueue(idleReq)
	if code != http.StatusCreated {
		t.Fatalf("new_session on idle lane = HTTP %d %v, want 201", code, body)
	}
	sideID, _ := body["id"].(string)
	e.c.step(ctx)
	if e.status(sideID) != queueStatusRunning {
		t.Fatalf("side item state = %s, want 进行中", e.status(sideID))
	}
	// Idempotent replay of the exact same running NewSession item must return 200 OK.
	code, body = postEnqueue(idleReq)
	if code != http.StatusOK || body["id"] != sideID {
		t.Fatalf("idempotent retry of running new_session = HTTP %d %v, want 200 id=%s", code, body, sideID)
	}
}

func TestQueueZombieTurnRunningRootCauseAndRecovery(t *testing.T) {
	t.Run("failedItem clears DispatchedAt so manual Running card never becomes 409 zombie", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()

		id := e.mustEnqueue("reproduce-jqg7pqsd-and-726a2sje")
		e.c.step(ctx)
		if got := e.c.lookup(id); got.Status != queueStatusRunning || got.DispatchedAt == nil {
			t.Fatalf("after step: status=%s dispatched=%v", got.Status, got.DispatchedAt)
		}

		// Executor reports failure (error_or_interrupted / agent_error) -> failedItem().
		if _, err := e.c.report(id, "finished", queueTurnReport{
			Status: queueReportFailed, Reason: "error_or_interrupted",
		}); err != nil {
			t.Fatal(err)
		}
		afterFail := e.c.lookup(id)
		if afterFail.Status != queueStatusQueued || afterFail.Executor != nil || afterFail.DispatchedAt != nil {
			t.Fatalf("after failure: status=%s exec=%v dispatched=%v, want queued/nil/nil",
				afterFail.Status, afterFail.Executor, afterFail.DispatchedAt)
		}

		// Operator manually tracks the unassigned card as 进行中 (exact q_jqg7pqsd / q_726a2sje trigger).
		runningCard, code, err := e.c.patch(id, queuePatchRequest{
			State:    queueStatusRunning,
			Evidence: []string{"manual tracking resumed"},
		})
		if code != http.StatusOK || err != nil {
			t.Fatalf("manual patch to 进行中 = HTTP %d %v", code, err)
		}
		if runningCard.DispatchedAt != nil || runningCard.TurnID != "" || runningCard.Attempt != "" {
			t.Fatalf("manual 进行中 retained stale execution metadata: dispatched=%v turn=%q attempt=%q",
				runningCard.DispatchedAt, runningCard.TurnID, runningCard.Attempt)
		}

		// Operator closes it with PATCH state=完成 -> must succeed (previously stuck at 409 turn_running!).
		doneCard, code, err := e.c.patch(id, queuePatchRequest{
			State:  queueStatusDone,
			Reason: "merged and verified",
		})
		if code != http.StatusOK || err != nil || doneCard.Status != queueStatusDone || doneCard.Result != queueResultDelivered {
			t.Fatalf("close manual 进行中 = HTTP %d %v card=%+v", code, err, doneCard)
		}
	})

	t.Run("legacy persisted WAL zombie (Executor==nil && DispatchedAt!=nil) recovers cleanly", func(t *testing.T) {
		for _, targetState := range []string{queueStatusDone, queueStatusCancelled, queueStatusQueued} {
			t.Run("patch-to-"+targetState, func(t *testing.T) {
				dir := t.TempDir()
				e := newQCEnv(t, dir)
				id := e.mustEnqueue("legacy-zombie")
				e.c.step(context.Background())

				// Corrupt state to match live production WAL of q_jqg7pqsdoqhelxu5dmiv:
				// Status=进行中, Executor=nil, DispatchedAt!=nil, TurnID!=empty, Attempt!=empty.
				e.c.mu.Lock()
				z := e.c.items[id].clone()
				z.Executor = nil
				z.LastError = "error_or_interrupted"
				if err := e.c.commitLocked("simulate legacy WAL zombie", z); err != nil {
					e.c.mu.Unlock()
					t.Fatal(err)
				}
				e.c.mu.Unlock()

				// Reload from WAL to verify cold-start recovery.
				reloaded := newQCEnv(t, dir)
				loaded := reloaded.c.lookup(id)
				if loaded.Status != queueStatusRunning || loaded.Executor != nil || loaded.DispatchedAt == nil {
					t.Fatalf("reloaded fixture mismatch: status=%s exec=%v dispatched=%v",
						loaded.Status, loaded.Executor, loaded.DispatchedAt)
				}

				// Stray turn finish report for the dead attempt must be ignored (must not clobber).
				if _, err := reloaded.c.report(id, "finished", queueTurnReport{
					Status: queueReportDone, TurnID: loaded.TurnID, Attempt: loaded.Attempt, Tail: "stray",
				}); err != nil {
					t.Fatal(err)
				}
				if reloaded.status(id) != queueStatusRunning {
					t.Fatalf("stray report mutated legacy zombie: status=%s", reloaded.status(id))
				}

				// PATCH to Done / Cancelled / Queued must immediately succeed and clear DispatchedAt.
				req := queuePatchRequest{State: targetState, Reason: "clean up legacy zombie"}
				got, code, err := reloaded.c.patch(id, req)
				if code != http.StatusOK || err != nil {
					t.Fatalf("patch legacy zombie to %s = HTTP %d %v, want 200", targetState, code, err)
				}
				if got.Status != targetState || got.DispatchedAt != nil {
					t.Fatalf("after recovery to %s: status=%s dispatched=%v", targetState, got.Status, got.DispatchedAt)
				}
			})
		}
	})

	t.Run("live running turn still returns 409; provably stale dispatched turn converges via PATCH", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()

		id := e.mustEnqueue("live-then-stale")
		e.c.step(ctx)
		active := e.c.lookup(id)

		// Executor confirms the turn is actively running.
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			ItemID: id, TurnID: active.TurnID,
		}
		e.advance(2 * time.Minute)

		// Negative control: genuinely live turn MUST still reject PATCH with 409 turn_running.
		for _, st := range []string{queueStatusDone, queueStatusCancelled, queueStatusQueued} {
			if _, code, err := e.c.patch(id, queuePatchRequest{State: st, Reason: "should reject"}); code != http.StatusConflict || err == nil {
				t.Fatalf("live turn patch to %s = HTTP %d %v, want 409", st, code, err)
			}
		}

		// Negative control: if auto-stop is already pending, PATCH must still return 409 even if fleet looks idle.
		e.c.mu.Lock()
		stopping := e.c.items[id].clone()
		stopAt := e.c.now()
		stopping.StopRequestedAt = &stopAt
		if err := e.c.commitLocked("simulate pending stop", stopping); err != nil {
			e.c.mu.Unlock()
			t.Fatal(err)
		}
		e.c.mu.Unlock()
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.advance(5 * time.Second)
		if _, code, err := e.c.patch(id, queuePatchRequest{State: queueStatusCancelled, Reason: "during stop"}); code != http.StatusConflict || err == nil {
			t.Fatalf("pending-stop patch = HTTP %d %v, want 409", code, err)
		}

		// Clear pending stop: now fleet is reachable, fresh (FetchedAt > StartedAt), and idle -> stale turn!
		e.c.mu.Lock()
		cleared := e.c.items[id].clone()
		cleared.StopRequestedAt = nil
		if err := e.c.commitLocked("clear pending stop", cleared); err != nil {
			e.c.mu.Unlock()
			t.Fatal(err)
		}
		e.c.mu.Unlock()

		// Without waiting for step(), PATCH state=完成 safely reconciles and converges!
		done, code, err := e.c.patch(id, queuePatchRequest{
			State:  queueStatusDone,
			Reason: "executor idle, closing stale running item",
		})
		if code != http.StatusOK || err != nil {
			t.Fatalf("reconcile stale turn via PATCH Done = HTTP %d %v", code, err)
		}
		if done.Status != queueStatusDone || done.DispatchedAt != nil {
			t.Fatalf("after stale PATCH Done: status=%s dispatched=%v", done.Status, done.DispatchedAt)
		}
		foundReconcileNote := false
		for _, h := range done.History {
			if strings.Contains(h.Note, "reconciled stale turn: lost-finish") {
				foundReconcileNote = true
				break
			}
		}
		if !foundReconcileNote {
			t.Fatalf("missing reconcile audit note in history: %+v", done.History)
		}
	})

	t.Run("stale turn released to Queued clears Executor and does not self-block NewSession reassignment", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()

		// Release to Queued without executor -> unassigned so it won't auto-redispatch.
		id1 := e.mustEnqueue("stale-to-queued")
		e.c.step(ctx)
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.advance(10 * time.Second)

		q1, code, err := e.c.patch(id1, queuePatchRequest{State: queueStatusQueued})
		if code != http.StatusOK || err != nil {
			t.Fatalf("stale PATCH Queued = HTTP %d %v", code, err)
		}
		if q1.Status != queueStatusQueued || q1.Executor != nil || q1.DispatchedAt != nil || q1.LastError != "lost-finish" {
			t.Fatalf("unexpected released queued state: status=%s exec=%v dispatched=%v last_error=%q",
				q1.Status, q1.Executor, q1.DispatchedAt, q1.LastError)
		}

		// Release stale NewSession item to Queued and reassign to same idle lane atomically.
		id2 := e.mustEnqueue("stale-newsession-reassign", func(r *queueEnqueueRequest) { r.NewSession = true })
		e.c.step(ctx)
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.advance(10 * time.Second)

		execRaw, _ := json.Marshal(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
		q2, code, err := e.c.patch(id2, queuePatchRequest{State: queueStatusQueued, Executor: execRaw})
		if code != http.StatusOK || err != nil {
			t.Fatalf("stale NewSession PATCH Queued+Executor = HTTP %d %v", code, err)
		}
		if q2.Status != queueStatusQueued || q2.Executor == nil || q2.DispatchedAt != nil {
			t.Fatalf("unexpected reassigned state: status=%s exec=%+v dispatched=%v", q2.Status, q2.Executor, q2.DispatchedAt)
		}
	})

	t.Run("unknown removed executor and TurnID mismatch converge after grace", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()

		id := e.mustEnqueue("removed-instance-item")
		e.c.step(ctx)
		// Remove instance completely from fleet views (Known=false, UnreachableSince=nil).
		e.c.views = func() map[string]queueView { return map[string]queueView{} }

		// Negative control: before queueExecutorGrace, still 409.
		e.advance(queueExecutorGrace - time.Second)
		if _, code, _ := e.c.patch(id, queuePatchRequest{State: queueStatusCancelled, Reason: "too early"}); code != http.StatusConflict {
			t.Fatalf("unknown executor before grace = HTTP %d, want 409", code)
		}

		// After queueExecutorGrace, PATCH converges cleanly.
		e.advance(2 * time.Second)
		got, code, err := e.c.patch(id, queuePatchRequest{State: queueStatusCancelled, Reason: "instance retired"})
		if code != http.StatusOK || err != nil || got.Status != queueStatusCancelled {
			t.Fatalf("unknown executor after grace = HTTP %d %v status=%s", code, err, got.Status)
		}

		// TurnID mismatch detection on reachable executor.
		e2 := newQCEnv(t, t.TempDir())
		id2 := e2.mustEnqueue("turn-mismatch-item")
		e2.c.step(ctx)
		e2.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			ItemID: id2, TurnID: "t_different_turn",
		}
		e2.advance(10 * time.Second)
		e2.c.step(ctx)
		if got2 := e2.c.lookup(id2); got2.Status != queueStatusQueued || got2.LastError != "lost-finish" || got2.DispatchedAt != nil {
			t.Fatalf("TurnID mismatch after step = status:%s err:%q dispatched:%v, want queued/lost-finish/nil",
				got2.Status, got2.LastError, got2.DispatchedAt)
		}
	})
}

package core

import (
	"bytes"
	"context"
	"encoding/json"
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

	patchHTTP := func(id string, body map[string]any) (int, map[string]any) {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest(http.MethodPatch, "/v1/queue/items/"+id, bytes.NewReader(raw)))
		var out map[string]any
		_ = json.Unmarshal(rr.Body.Bytes(), &out)
		return rr.Code, out
	}

	errStr := func(body map[string]any) string {
		s, _ := body["error"].(string)
		return s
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
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy || !strings.Contains(errStr(body), "running item "+running) {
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

	// Negative control 2: unassigned NewSession item cannot bypass via HTTP PATCH executor onto busy lane.
	unassigned := e.mustEnqueue("unassigned-side", func(r *queueEnqueueRequest) {
		r.Executor = nil
		r.Instance, r.Project, r.SessionKey = "", "", ""
		r.Title = "unassigned side session"
		r.NewSession = true
	})
	pCode, pBody := patchHTTP(unassigned, map[string]any{
		"executor": map[string]any{"instance": qcLocal, "project": qcProject, "session_key": qcKey},
	})
	if pCode != http.StatusConflict || pBody["code"] != queueCodeSessionBusy {
		t.Fatalf("HTTP PATCH executor onto busy lane = HTTP %d %v, want 409 %s", pCode, pBody, queueCodeSessionBusy)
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

	// Complete the running turn and cancel the queued cron order so the primary lane becomes idle.
	if _, err := e.c.report(running, "finished", queueTurnReport{Status: queueReportDone, Tail: "done"}); err != nil {
		t.Fatal(err)
	}
	if cronID := e.c.keys["cron:patrol-1:20261211T1800"]; cronID != "" {
		if _, cCode, err := e.c.cancel(cronID, "clear lane"); cCode != http.StatusOK || err != nil {
			t.Fatalf("cancel cron = HTTP %d %v", cCode, err)
		}
	}

	// Negative control 3: executor reports human busy -> 409 session_busy mentioning human.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "busy", TurnSource: "human",
	}
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-human-busy",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session during human turn",
		NewSession:     true,
	})
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy || !strings.Contains(errStr(body), "human") {
		t.Fatalf("new_session on human-busy lane = HTTP %d %v, want 409 %s (human)", code, body, queueCodeSessionBusy)
	}

	// Negative control 4: executor reports starting -> 409 session_busy mentioning starting.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "starting",
	}
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-starting-busy",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session during starting",
		NewSession:     true,
	})
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy || !strings.Contains(errStr(body), "starting") {
		t.Fatalf("new_session on starting lane = HTTP %d %v, want 409 %s (starting)", code, body, queueCodeSessionBusy)
	}

	// Negative control 5: superseded order with in-flight takeover stop RPC -> 409 session_busy.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
	e.c.mu.Lock()
	if e.c.takeoverStops == nil {
		e.c.takeoverStops = map[string]bool{}
	}
	e.c.takeoverStops[running] = true
	e.c.mu.Unlock()
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-takeover-stop-inflight",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session during takeover stop",
		NewSession:     true,
	})
	e.c.mu.Lock()
	delete(e.c.takeoverStops, running)
	e.c.mu.Unlock()
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy || !strings.Contains(errStr(body), "turn start/stop in progress") {
		t.Fatalf("new_session during takeover stop = HTTP %d %v, want 409 %s", code, body, queueCodeSessionBusy)
	}

	// Negative control 6: known executor temporarily unreachable -> 409 session_busy (cannot verify idle).
	origViews := e.c.views
	fetchedAt := e.c.now()
	e.c.views = func() map[string]queueView {
		return map[string]queueView{
			qcLocal: {Known: true, Reachable: false, FetchedAt: &fetchedAt},
		}
	}
	code, body = postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-unreachable-executor",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "side session while executor unreachable",
		NewSession:     true,
	})
	e.c.views = origViews
	if code != http.StatusConflict || body["code"] != queueCodeSessionBusy || !strings.Contains(errStr(body), "executor unreachable") {
		t.Fatalf("new_session while executor unreachable = HTTP %d %v, want 409 %s", code, body, queueCodeSessionBusy)
	}

	// Positive control 3: lane returns to idle -> NewSession enqueues (201), a concurrent second
	// non-cron NewSession before step() is rejected (409 session_busy), and after step() an
	// idempotent retry of the running item returns 200 OK instead of 409.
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
	code2, body2 := postEnqueue(queueEnqueueRequest{
		IdempotencyKey: "side-back-to-back",
		Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		Prompt:         "second side session before step",
		NewSession:     true,
	})
	if code2 != http.StatusConflict || body2["code"] != queueCodeSessionBusy || !strings.Contains(errStr(body2), "queued new_session item "+sideID) {
		t.Fatalf("back-to-back new_session before step = HTTP %d %v, want 409 %s", code2, body2, queueCodeSessionBusy)
	}
	e.c.step(ctx)
	if e.status(sideID) != queueStatusRunning {
		t.Fatalf("side item state = %s, want 进行中", e.status(sideID))
	}
	// Idempotent replay of the exact same running NewSession item must return 200 OK.
	code, body = postEnqueue(idleReq)
	if code != http.StatusOK || body["id"] != sideID {
		t.Fatalf("idempotent retry of running new_session = HTTP %d %v, want 200 id=%s", code, body, sideID)
	}

	// Negative control 7: even if sideID hits turnTimeout while executor still reports row.State=="busy"
	// with row.ItemID==sideID, PATCH {state:"待办", executor:L} MUST still reject with 409 session_busy.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "busy",
		ItemID: sideID, TurnID: e.c.lookup(sideID).TurnID,
	}
	e.advance(e.c.turnTimeout + time.Second)
	pCode, pBody = patchHTTP(sideID, map[string]any{
		"state":    queueStatusQueued,
		"executor": map[string]any{"instance": qcLocal, "project": qcProject, "session_key": qcKey},
	})
	if pCode != http.StatusConflict || pBody["code"] != queueCodeSessionBusy {
		t.Fatalf("timed-out NewSession self-reassign onto busy executor = HTTP %d %v, want 409 %s", pCode, pBody, queueCodeSessionBusy)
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
		if runningCard.DispatchedAt != nil || runningCard.TurnID != "" || runningCard.Attempt != "" || runningCard.LastError != "" {
			t.Fatalf("manual 进行中 retained stale execution metadata: dispatched=%v turn=%q attempt=%q err=%q",
				runningCard.DispatchedAt, runningCard.TurnID, runningCard.Attempt, runningCard.LastError)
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

	t.Run("legacy persisted WAL zombie (Executor==nil && DispatchedAt!=nil) recovers cleanly and skips bogus RPCs", func(t *testing.T) {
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

				// PATCH to Done / Cancelled / Queued must immediately succeed and scrub all stale execution fields.
				req := queuePatchRequest{State: targetState, Reason: "clean up legacy zombie"}
				got, code, err := reloaded.c.patch(id, req)
				if code != http.StatusOK || err != nil {
					t.Fatalf("patch legacy zombie to %s = HTTP %d %v, want 200", targetState, code, err)
				}
				if got.Status != targetState || got.DispatchedAt != nil || got.ExecutionStartedAt != nil ||
					got.TurnID != "" || got.Attempt != "" || got.LastError != "" {
					t.Fatalf("after recovery to %s: status=%s dispatched=%v execStart=%v turn=%q attempt=%q err=%q",
						targetState, got.Status, got.DispatchedAt, got.ExecutionStartedAt, got.TurnID, got.Attempt, got.LastError)
				}
			})
		}

		// Legacy WAL zombie with WakeSourceOnFinish=true after a prior failed-attempt wake must still
		// deliver its completion wake on PATCH state=完成 (not collide on cb:<id>:<staleAttempt>),
		// and another legacy zombie must support atomic PATCH {state:待办, executor:...}.
		t.Run("legacy-zombie-wake-delivery-and-atomic-reassign", func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			id := e.mustEnqueue("legacy-zombie-wake", func(r *queueEnqueueRequest) {
				r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
				r.WakeSourceOnFinish = true
			})
			e.c.step(ctx)
			orig := e.c.lookup(id)
			origDispatched := *orig.DispatchedAt
			// Simulate original failure (which emits failure wake cb:<id>:<attempt>) followed by legacy zombie state.
			if _, err := e.c.report(id, "finished", queueTurnReport{
				Status: queueReportFailed, Reason: "error_or_interrupted",
			}); err != nil {
				t.Fatal(err)
			}
			wakesBefore := len(e.completions())
			if wakesBefore != 1 {
				t.Fatalf("expected 1 failure wake, got %d", wakesBefore)
			}
			e.c.mu.Lock()
			z := e.c.items[id].clone()
			z.Status = queueStatusRunning
			z.DispatchedAt = &origDispatched
			if err := e.c.commitLocked("simulate legacy WAL zombie after failure wake", z); err != nil {
				e.c.mu.Unlock()
				t.Fatal(err)
			}
			e.c.mu.Unlock()

			done, code, err := e.c.patch(id, queuePatchRequest{State: queueStatusDone, Reason: "resolved manually"})
			if code != http.StatusOK || err != nil {
				t.Fatalf("close legacy zombie = HTTP %d %v", code, err)
			}
			if done.Attempt != "" || done.TurnID != "" || done.LastError != "" || done.DispatchedAt != nil {
				t.Fatalf("stale fields left after close: attempt=%q turn=%q err=%q dispatched=%v",
					done.Attempt, done.TurnID, done.LastError, done.DispatchedAt)
			}
			if len(e.completions()) != wakesBefore+1 {
				t.Fatalf("completion wake dropped on legacy zombie close: wakes=%d, want %d", len(e.completions()), wakesBefore+1)
			}

			// Atomic PATCH {state:待办, executor:...} on a legacy WAL zombie succeeds in one call.
			e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
			id2 := e.mustEnqueue("legacy-zombie-atomic-reassign")
			e.c.step(ctx)
			if e.status(id2) != queueStatusRunning {
				t.Fatalf("id2 state after step = %s, want 进行中", e.status(id2))
			}
			e.c.mu.Lock()
			z2 := e.c.items[id2].clone()
			z2.Executor = nil
			z2.LastError = "error_or_interrupted"
			if err := e.c.commitLocked("simulate legacy WAL zombie", z2); err != nil {
				e.c.mu.Unlock()
				t.Fatal(err)
			}
			e.c.mu.Unlock()
			e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}

			execRaw, _ := json.Marshal(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
			reassigned, rCode, rErr := e.c.patch(id2, queuePatchRequest{State: queueStatusQueued, Executor: execRaw})
			if rCode != http.StatusOK || rErr != nil {
				t.Fatalf("atomic reassign legacy zombie = HTTP %d %v", rCode, rErr)
			}
			if reassigned.Status != queueStatusQueued || reassigned.Executor == nil || reassigned.DispatchedAt != nil || reassigned.LastError != "" {
				t.Fatalf("unexpected atomic reassign state: status=%s exec=%+v dispatched=%v err=%q",
					reassigned.Status, reassigned.Executor, reassigned.DispatchedAt, reassigned.LastError)
			}
		})

		// Legacy WAL zombie must NOT emit steerTurn / stopTurn RPCs and must NOT collide with live append-running.
		t.Run("append-steer-takeover-and-append-running-isolation", func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			steers, stops := 0, 0
			e.c.steerTurn = func(context.Context, string, queueSteerTurnRequest) (int, error) {
				steers++
				return http.StatusOK, nil
			}
			e.c.stopTurn = func(context.Context, string, queueStopRequest) error {
				stops++
				return nil
			}

			zombieID := e.mustEnqueue("legacy-zombie-append", func(r *queueEnqueueRequest) {
				r.Line, r.Batch = "L1", "B1"
			})
			e.c.step(ctx)
			e.c.mu.Lock()
			z := e.c.items[zombieID].clone()
			z.Executor = nil
			if err := e.c.commitLocked("simulate legacy WAL zombie", z); err != nil {
				e.c.mu.Unlock()
				t.Fatal(err)
			}
			e.c.mu.Unlock()
			e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}

			// 1. Supplement on legacy zombie must NOT call steerTurn or mark Offered=true.
			src := &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
			res, code, err := e.c.appendOrder(ctx, zombieID, queueAppendMatch{
				queueSteerRequest: queueSteerRequest{
					Key: "supp-zombie", Kind: queueAppendSupplement, Source: src, Prompt: "extra note",
				},
			})
			if code != http.StatusOK || err != nil {
				t.Fatalf("supplement on legacy zombie = HTTP %d %v", code, err)
			}
			if steers != 0 || res.Offered {
				t.Fatalf("supplement on legacy zombie invoked steerTurn=%d offered=%v, want 0/false", steers, res.Offered)
			}

			// 2. Live running order on the same (lane, line, batch) must match append-running cleanly without 409 collision.
			liveID := e.mustEnqueue("live-order-same-batch", func(r *queueEnqueueRequest) {
				r.Line, r.Batch = "L1", "B1"
			})
			e.c.step(ctx)
			if e.status(liveID) != queueStatusRunning {
				t.Fatalf("live order state = %s, want 进行中", e.status(liveID))
			}
			e.c.mu.Lock()
			matched, mCode, mErr := e.c.findAppendTargetLocked("", queueAppendMatch{
				Executor: queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
				Line:     "L1", Batch: "B1",
			}, "live-match-key")
			e.c.mu.Unlock()
			if mCode != http.StatusOK || mErr != nil || matched.ID != liveID {
				t.Fatalf("findAppendTargetLocked = HTTP %d %v matched=%v, want liveID=%s", mCode, mErr, matched, liveID)
			}

			// 3. Takeover on legacy zombie must NOT invoke stopTurn RPC.
			_, tCode, tErr := e.c.appendOrder(ctx, zombieID, queueAppendMatch{
				queueSteerRequest: queueSteerRequest{
					Key: "takeover-zombie", Kind: queueAppendTakeover, Source: src, Prompt: "takeover", SupersededBy: liveID,
				},
			})
			if tCode != http.StatusOK || tErr != nil {
				t.Fatalf("takeover on legacy zombie = HTTP %d %v", tCode, tErr)
			}
			if stops != 0 {
				t.Fatalf("takeover on legacy zombie invoked stopTurn %d times, want 0", stops)
			}
		})
	})

	t.Run("live running turn still returns HTTP 409 turn_running; provably stale dispatched turn converges via PATCH and clears stall LastError", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		mux := http.NewServeMux()
		e.c.register(mux)

		patchHTTP := func(id string, body map[string]any) (int, map[string]any) {
			t.Helper()
			raw, _ := json.Marshal(body)
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, httptest.NewRequest(http.MethodPatch, "/v1/queue/items/"+id, bytes.NewReader(raw)))
			var out map[string]any
			_ = json.Unmarshal(rr.Body.Bytes(), &out)
			return rr.Code, out
		}

		id := e.mustEnqueue("live-then-stale")
		e.c.step(ctx)
		active := e.c.lookup(id)

		// Executor confirms the turn is actively running.
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			ItemID: id, TurnID: active.TurnID,
		}
		e.advance(2 * time.Minute)

		// Negative control: genuinely live turn MUST still reject HTTP PATCH to Done/Queued with 409 code=turn_running.
		// (Operator cancellation via PATCH state=取消 is handled terminally by CancelStopPending.)
		for _, st := range []string{queueStatusDone, queueStatusQueued} {
			code, body := patchHTTP(id, map[string]any{"state": st, "reason": "should reject"})
			if code != http.StatusConflict || body["code"] != queueCodeTurnRunning {
				t.Fatalf("live turn HTTP PATCH to %s = HTTP %d %v, want 409 %s", st, code, body, queueCodeTurnRunning)
			}
		}

		// Negative control: if auto-stop is already pending, PATCH to Done/Queued must still return 409 even if fleet looks idle.
		e.c.mu.Lock()
		stopping := e.c.items[id].clone()
		stopAt := e.c.now()
		stopping.StopRequestedAt = &stopAt
		stopping.Stalled = true
		stopping.LastError = "执行方 15 分钟无事件"
		if err := e.c.commitLocked("simulate pending stop after stall", stopping); err != nil {
			e.c.mu.Unlock()
			t.Fatal(err)
		}
		e.c.mu.Unlock()
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.advance(5 * time.Second)
		for _, st := range []string{queueStatusDone, queueStatusQueued} {
			if code, body := patchHTTP(id, map[string]any{"state": st, "reason": "during stop"}); code != http.StatusConflict || body["code"] != queueCodeTurnRunning {
				t.Fatalf("pending-stop HTTP PATCH to %s = HTTP %d %v, want 409 %s", st, code, body, queueCodeTurnRunning)
			}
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

		// Without waiting for step(), PATCH state=完成 safely reconciles, clears prior stall LastError, and converges!
		done, code, err := e.c.patch(id, queuePatchRequest{
			State:  queueStatusDone,
			Reason: "executor idle, closing stale running item",
		})
		if code != http.StatusOK || err != nil {
			t.Fatalf("reconcile stale turn via PATCH Done = HTTP %d %v", code, err)
		}
		if done.Status != queueStatusDone || done.DispatchedAt != nil || done.LastError != "" || done.Stalled {
			t.Fatalf("after stale PATCH Done: status=%s dispatched=%v last_error=%q stalled=%v",
				done.Status, done.DispatchedAt, done.LastError, done.Stalled)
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

	t.Run("stale turn released to Queued handles omitted/null/new executor and clears prior stall LastError", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()

		// 1. Omitted executor -> unassigned with LastError=lost-finish.
		id1 := e.mustEnqueue("stale-to-queued-omitted")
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

		// 2. Explicit JSON null executor -> same symmetric behavior (unassigned + LastError=lost-finish).
		idNull := e.mustEnqueue("stale-to-queued-null-exec")
		e.c.step(ctx)
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.advance(10 * time.Second)

		qNull, code, err := e.c.patch(idNull, queuePatchRequest{State: queueStatusQueued, Executor: json.RawMessage("null")})
		if code != http.StatusOK || err != nil {
			t.Fatalf("stale PATCH Queued + executor:null = HTTP %d %v", code, err)
		}
		if qNull.Status != queueStatusQueued || qNull.Executor != nil || qNull.DispatchedAt != nil || qNull.LastError != "lost-finish" {
			t.Fatalf("unexpected executor:null queued state: status=%s exec=%v dispatched=%v last_error=%q",
				qNull.Status, qNull.Executor, qNull.DispatchedAt, qNull.LastError)
		}

		// 3. Stale NewSession item with prior stall LastError atomically reassigned to idle lane -> LastError cleared!
		id2 := e.mustEnqueue("stale-newsession-reassign", func(r *queueEnqueueRequest) { r.NewSession = true })
		e.c.step(ctx)
		e.c.mu.Lock()
		stalled := e.c.items[id2].clone()
		stalled.Stalled = true
		stalled.LastError = "执行方 15 分钟无事件"
		if err := e.c.commitLocked("simulate stall before idle", stalled); err != nil {
			e.c.mu.Unlock()
			t.Fatal(err)
		}
		e.c.mu.Unlock()
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.advance(10 * time.Second)

		execRaw, _ := json.Marshal(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
		q2, code, err := e.c.patch(id2, queuePatchRequest{State: queueStatusQueued, Executor: execRaw})
		if code != http.StatusOK || err != nil {
			t.Fatalf("stale NewSession PATCH Queued+Executor = HTTP %d %v", code, err)
		}
		if q2.Status != queueStatusQueued || q2.Executor == nil || q2.DispatchedAt != nil || q2.LastError != "" || q2.Stalled {
			t.Fatalf("unexpected reassigned state: status=%s exec=%+v dispatched=%v last_error=%q stalled=%v",
				q2.Status, q2.Executor, q2.DispatchedAt, q2.LastError, q2.Stalled)
		}
	})

	t.Run("unknown removed executor, unreachable executor, dispatch_failed, TurnID mismatch, and nil views guard", func(t *testing.T) {
		// 1. Nil c.views must NEVER falsely trigger !view.Known after queueExecutorGrace.
		eNil := newQCEnv(t, t.TempDir())
		idNil := eNil.mustEnqueue("nil-views-guard")
		eNil.c.step(context.Background())
		eNil.c.views = nil
		eNil.advance(queueExecutorGrace + time.Minute)
		if _, code, _ := eNil.c.patch(idNil, queuePatchRequest{State: queueStatusDone, Reason: "no fleet"}); code != http.StatusConflict {
			t.Fatalf("patch with c.views==nil after grace = HTTP %d, want 409", code)
		}

		// 2. Removed instance (empty non-nil map: Known=false, UnreachableSince=nil) converges after grace.
		e := newQCEnv(t, t.TempDir())
		id := e.mustEnqueue("removed-instance-item")
		e.c.step(context.Background())
		e.c.views = func() map[string]queueView { return map[string]queueView{} }

		e.advance(queueExecutorGrace - time.Second)
		if _, code, _ := e.c.patch(id, queuePatchRequest{State: queueStatusDone, Reason: "too early"}); code != http.StatusConflict {
			t.Fatalf("unknown executor before grace = HTTP %d, want 409", code)
		}
		e.advance(2 * time.Second)
		got, code, err := e.c.patch(id, queuePatchRequest{State: queueStatusDone, Reason: "instance retired"})
		if code != http.StatusOK || err != nil || got.Status != queueStatusDone {
			t.Fatalf("unknown executor after grace = HTTP %d %v status=%s", code, err, got.Status)
		}

		// 3. Unreachable executor converges via PATCH after queueExecutorGrace.
		eUnreach := newQCEnv(t, t.TempDir())
		idUnreach := eUnreach.mustEnqueue("unreachable-item")
		eUnreach.c.step(context.Background())
		unreachSince := eUnreach.c.now()
		eUnreach.c.views = func() map[string]queueView {
			return map[string]queueView{
				qcLocal: {Known: true, Reachable: false, UnreachableSince: &unreachSince},
			}
		}
		eUnreach.advance(queueExecutorGrace - time.Second)
		if _, code, _ := eUnreach.c.patch(idUnreach, queuePatchRequest{State: queueStatusDone, Reason: "too early"}); code != http.StatusConflict {
			t.Fatalf("unreachable executor before grace = HTTP %d, want 409", code)
		}
		eUnreach.advance(2 * time.Second)
		gotUnreach, code, err := eUnreach.c.patch(idUnreach, queuePatchRequest{State: queueStatusDone, Reason: "host dead"})
		if code != http.StatusOK || err != nil || gotUnreach.Status != queueStatusDone || gotUnreach.DispatchedAt != nil {
			t.Fatalf("unreachable executor after grace = HTTP %d %v status=%s dispatched=%v", code, err, gotUnreach.Status, gotUnreach.DispatchedAt)
		}

		// 4. dispatch_failed (StartedAt == nil past dispatchTimeout, not inflight) converges via PATCH.
		eDisp := newQCEnv(t, t.TempDir())
		idDisp := eDisp.mustEnqueue("dispatch-failed-item")
		eDisp.c.step(context.Background())
		eDisp.c.mu.Lock()
		stuckDisp := eDisp.c.items[idDisp].clone()
		stuckDisp.StartedAt = nil
		if err := eDisp.c.commitLocked("simulate lost start report", stuckDisp); err != nil {
			eDisp.c.mu.Unlock()
			t.Fatal(err)
		}
		eDisp.c.mu.Unlock()
		eDisp.advance(eDisp.c.dispatchTimeout - time.Second)
		if _, code, _ := eDisp.c.patch(idDisp, queuePatchRequest{State: queueStatusDone, Reason: "too early"}); code != http.StatusConflict {
			t.Fatalf("dispatch_failed before timeout = HTTP %d, want 409", code)
		}
		eDisp.advance(2 * time.Second)
		gotDisp, code, err := eDisp.c.patch(idDisp, queuePatchRequest{State: queueStatusDone, Reason: "dispatch timed out"})
		if code != http.StatusOK || err != nil || gotDisp.Status != queueStatusDone || gotDisp.DispatchedAt != nil {
			t.Fatalf("dispatch_failed PATCH = HTTP %d %v status=%s dispatched=%v", code, err, gotDisp.Status, gotDisp.DispatchedAt)
		}

		// 5. TurnID mismatch detection on reachable executor.
		e2 := newQCEnv(t, t.TempDir())
		id2 := e2.mustEnqueue("turn-mismatch-item")
		e2.c.step(context.Background())
		e2.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			ItemID: id2, TurnID: "t_different_turn",
		}
		e2.advance(10 * time.Second)
		e2.c.step(context.Background())
		if got2 := e2.c.lookup(id2); got2.Status != queueStatusQueued || got2.LastError != "lost-finish" || got2.DispatchedAt != nil {
			t.Fatalf("TurnID mismatch after step = status:%s err:%q dispatched:%v, want queued/lost-finish/nil",
				got2.Status, got2.LastError, got2.DispatchedAt)
		}
	})
}

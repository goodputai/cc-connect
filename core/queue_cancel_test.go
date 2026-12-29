package core

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const cancelTestKey = "test:chat:commander"

func queueCancelHTTP(c *queueCenter, method, path, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	c.register(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	return w
}

func queueCancelHarness(t *testing.T) (*qcEnv, *Engine, *tqPlatform, *tfAgent, chan qxReport) {
	t.Helper()
	env, engine, platform, agent, reports, _ := queueCancelExecutorHarness(t)
	return env, engine, platform, agent, reports
}

func queueCancelExecutorHarness(t *testing.T) (*qcEnv, *Engine, *tqPlatform, *tfAgent, chan qxReport, *queueExecutor) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	engine, platform, agent := qxEnv(t)
	engine.ReceiveMessage(platform, &Message{
		Platform: platform.Name(), SessionKey: cancelTestKey, UserID: "commander", Content: "seed",
		ReplyCtx: tfContext{"chat", "", "root"},
	})
	tfNext(t, agent, "seed").s.finish("ready")
	qxIdle(t, engine, cancelTestKey)

	env := newQCEnv(t, t.TempDir())
	env.idle(qcProject, cancelTestKey)
	reports := make(chan qxReport, 12)
	api := &APIServer{engines: map[string]*Engine{qcProject: engine}}
	executor := newQueueExecutor(api, ctx, func(_ context.Context, id, event string, body queueTurnReport) error {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		w := queueCancelHTTP(env.c, http.MethodPost, "/v1/turns/"+id+"/"+event, string(data))
		if w.Code != http.StatusOK {
			return fmt.Errorf("queue report %s %s: HTTP %d %s", id, event, w.Code, w.Body)
		}
		reports <- qxReport{id, event, body}
		return nil
	})
	executor.halt = func(string) (bool, error) { return false, nil }
	env.c.startTurn = func(_ context.Context, _ string, req queueTurnRequest) (queueTurnReport, int, error) {
		return executor.accept(req)
	}
	env.c.stopTurn = func(ctx context.Context, _ string, req queueStopRequest) error {
		_, err := executor.stop(ctx, req)
		return err
	}
	return env, engine, platform, agent, reports, executor
}

func awaitQueueCancelReport(t *testing.T, reports <-chan qxReport, id, event string) queueTurnReport {
	t.Helper()
	select {
	case got := <-reports:
		if got.item != id || got.event != event {
			t.Fatalf("report = %+v; want %s %s", got, id, event)
		}
		return got.body
	case <-time.After(5 * time.Second):
		t.Fatalf("no %s report for %s", event, id)
		return queueTurnReport{}
	}
}

func cancelFixtureItem(req *queueEnqueueRequest) {
	req.SessionKey, req.Board, req.Line, req.Title = cancelTestKey, &queueBoard{Name: "A"}, "f1", "F1 check"
	req.Owner, req.RegisteredBy, req.Due = "executor", "commander", "2026-11-27 12:00"
}

func TestQueueCancelHTTPIdempotentAndDependencyEffects(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("queued target", withWake)
	child := env.mustEnqueue("downstream", withWake, func(req *queueEnqueueRequest) {
		req.WaitsOn = &queueWaits{IDs: []string{id}}
	})
	path := "/v1/queue/items/" + id
	missing := queueCancelHTTP(env.c, http.MethodPost, path+"/cancel", `{"reason":" "}`)
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("missing reason = %d %s", missing.Code, missing.Body)
	}
	w := queueCancelHTTP(env.c, http.MethodPost, path+"/cancel", `{"reason":"change executor"}`)
	got := env.c.lookup(id)
	if w.Code != http.StatusOK || got.Status != queueStatusCancelled || got.Reason != "change executor" ||
		len(got.Evidence) != 1 || got.Evidence[0] != got.Reason || got.FinishedAt == nil {
		t.Fatalf("cancel queued = %d %s; item %+v", w.Code, w.Body, got)
	}
	for _, method := range []string{http.MethodPost, http.MethodPatch} {
		url := path
		if method == http.MethodPost {
			url += "/cancel"
		}
		w = queueCancelHTTP(env.c, method, url, `{"state":"取消","reason":"overwrite reason"}`)
		if again := env.c.lookup(id); w.Code != http.StatusOK || again.Revision != got.Revision || again.Reason != got.Reason {
			t.Fatalf("repeat %s changed outcome: HTTP %d %s", method, w.Code, w.Body)
		}
	}
	if downstream := env.c.lookup(child); downstream.Status != queueStatusQueued ||
		!strings.Contains(downstream.LastError, id+" 已取消") {
		t.Fatalf("downstream cancellation effects missing: %+v", downstream)
	}
	if wakes := env.completions(); len(wakes) != 1 || !strings.Contains(wakes[0].Prompt, child) ||
		!strings.Contains(wakes[0].Prompt, id+" 已取消") {
		t.Fatalf("wanted exactly the dependency notice, got %+v", wakes)
	}
	env.c.step(context.Background())
	if ids := env.sentIDs(); len(ids) != 1 || ids[0] == id || ids[0] == child {
		t.Fatalf("cancelled or blocked item dispatched: %v", ids)
	}
	done := env.mustEnqueue("already done")
	requireQueuePatch(t, env.c, done, setQueueState(queueStatusDone, "finished"), http.StatusOK)
	w = queueCancelHTTP(env.c, http.MethodPost, "/v1/queue/items/"+done+"/cancel", `{"reason":"too late"}`)
	if w.Code != http.StatusConflict || env.status(done) != queueStatusDone {
		t.Fatalf("cancel done = %d %s", w.Code, w.Body)
	}
}

func TestQueueCancelRunningStopsExecutorAndRejectsLateOutcome(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPatch} {
		t.Run(method, func(t *testing.T) {
			env, _, _, agent, reports := queueCancelHarness(t)
			id := env.mustEnqueue("active order", cancelFixtureItem, withWake)
			follow := env.mustEnqueue("next order", cancelFixtureItem)
			env.c.step(context.Background())
			turn := tfNext(t, agent, "active order")
			started := awaitQueueCancelReport(t, reports, id, "started")
			path := "/v1/queue/items/" + id
			if method == http.MethodPost {
				path += "/cancel"
			}
			w := queueCancelHTTP(env.c, method, path, `{"state":"取消","reason":"operator changed executor"}`)
			if it := env.c.lookup(id); w.Code != http.StatusOK || it.Status != queueStatusCancelled || !it.CancelStopPending {
				t.Fatalf("cancel running = HTTP %d %s; want 200 with a durable stop pending", w.Code, w.Body)
			}
			env.busy(qcProject, cancelTestKey, id)
			env.c.step(context.Background())
			awaitQueueCancelReport(t, reports, id, "finished")
			if turn.s.Alive() {
				t.Fatal("cancel did not close the old backend")
			}
			late := queueTurnReport{Attempt: started.Attempt, TurnID: started.TurnID, Status: queueReportDone, Tail: "late result"}
			for _, event := range []string{"started", "finished"} {
				body, _ := json.Marshal(late)
				w = queueCancelHTTP(env.c, http.MethodPost, "/v1/turns/"+id+"/"+event, string(body))
				if w.Code != http.StatusOK {
					t.Fatalf("late %s = HTTP %d %s", event, w.Code, w.Body)
				}
			}
			restart := newQCEnv(t, env.c.dir)
			if it := restart.c.lookup(id); it.Status != queueStatusCancelled || it.Reason != "operator changed executor" ||
				it.Tail != "" || it.CheckRestart || it.RestartPending || it.CancelStopPending {
				t.Fatalf("cancelled result changed on replay: %+v", it)
			}
			if restart.status(follow) != queueStatusQueued || len(restart.completions()) != 0 {
				t.Fatal("cancel finished another item or woke the original source")
			}
		})
	}
}

func TestQueueCancelDuringStartingAndReplayStillStopsOriginalAttempt(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("racing start")
	follow := env.mustEnqueue("next order")
	start := make(chan queueTurnRequest, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	env.c.startTurn = func(_ context.Context, _ string, req queueTurnRequest) (queueTurnReport, int, error) {
		start <- req
		<-release
		return queueTurnReport{TurnID: "t_ack"}, http.StatusAccepted, nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		env.c.step(context.Background())
	}()
	var req queueTurnRequest
	select {
	case req = <-start:
	case <-time.After(5 * time.Second):
		t.Fatal("no start RPC")
	}
	w := queueCancelHTTP(env.c, http.MethodPost, "/v1/queue/items/"+id+"/cancel", `{"reason":"withdrawn during dispatch"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("cancel in-flight start = HTTP %d %s", w.Code, w.Body)
	}
	early := env.c.lookup(id)
	if !early.CancelStopPending || early.TurnID != "" {
		t.Fatalf("missing durable stop intent before start acknowledgement: %+v", early)
	}
	env.c.step(context.Background())
	if env.status(follow) != queueStatusQueued {
		t.Fatal("successor dispatched while cancelled start was still in flight")
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("start RPC did not settle")
	}
	restart := newQCEnv(t, env.c.dir)
	var stopped []queueStopRequest
	restart.c.stopTurn = func(_ context.Context, _ string, stop queueStopRequest) error {
		stopped = append(stopped, stop)
		return nil
	}
	restart.c.step(context.Background())
	if len(stopped) != 1 || stopped[0].ItemID != id || stopped[0].TurnID != "t_ack" ||
		stopped[0].Attempt != req.Attempt || !stopped[0].Takeover {
		t.Fatalf("wrong stop after WAL replay: %+v", stopped)
	}
	if it := restart.c.lookup(id); it.Status != queueStatusCancelled || it.CancelStopPending || restart.status(follow) != queueStatusQueued {
		t.Fatalf("stop changed cancelled state or dispatched next work early: %+v", it)
	}
	restart.c.step(context.Background())
	if ids := restart.sentIDs(); len(ids) != 1 || ids[0] != follow || len(stopped) != 1 {
		t.Fatalf("lane did not resume at successor or stop resent: %v %+v", ids, stopped)
	}
}

func TestQueueCancelStopRetriesAfterFreshObservation(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("cancel then retry")
	env.c.step(context.Background())
	active := env.c.lookup(id)
	env.mu.Lock()
	env.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "busy", ItemID: id, TurnID: active.TurnID,
	}
	env.mu.Unlock()
	calls := 0
	env.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		if req.Attempt != active.Attempt || req.TurnID != active.TurnID {
			t.Fatalf("stop targeted another execution: %+v", req)
		}
		calls++
		if calls == 1 {
			return errQueueTurnChanged
		}
		return nil
	}
	if _, status, err := env.c.cancel(id, "withdrawn"); status != http.StatusOK || err != nil {
		t.Fatalf("cancel: %d %v", status, err)
	}
	env.c.step(context.Background())
	env.c.step(context.Background())
	if calls != 1 || env.status(id) != queueStatusCancelled {
		t.Fatalf("cancel retried against stale session view: %d calls", calls)
	}
	fetch := env.c.views
	stale := fetch()
	env.advance(env.c.tick)
	env.c.views = func() map[string]queueView { return stale }
	env.c.step(context.Background())
	if calls != 1 {
		t.Fatal("deadline alone allowed a retry with an older fleet view")
	}
	env.c.views = fetch
	env.c.step(context.Background())
	if calls != 1 {
		t.Fatal("a view stamped exactly at the deadline allowed a retry")
	}
	env.advance(time.Nanosecond)
	env.c.step(context.Background())
	if it := env.c.lookup(id); calls != 2 || it.CancelStopPending || !it.TakeoverStopAccepted || it.Status != queueStatusCancelled {
		t.Fatalf("fresh view did not settle the force stop: %d calls, %+v", calls, it)
	}
}

func TestQueueCancelStartingTurnUsesTickWithLiveLocalViews(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("starting backend")
	env.c.step(context.Background())
	active := env.c.lookup(id)
	env.mu.Lock()
	env.rows[qcProject+"\x00"+qcKey] = queueSession{
		Project: qcProject, SessionKey: qcKey, State: "busy", ItemID: id, TurnID: active.TurnID,
	}
	env.mu.Unlock()
	views := env.c.views
	env.c.views = func() map[string]queueView {
		// As with a local center, every read creates a fresh FetchedAt,
		// even when the executor is still registering the same backend.
		env.advance(time.Microsecond)
		return views()
	}

	var calls []time.Time
	backendReady, backendStopped := false, false
	env.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		if req.Attempt != active.Attempt || req.TurnID != active.TurnID {
			t.Fatalf("stop targeted another turn: %+v", req)
		}
		calls = append(calls, env.c.now())
		if !backendReady {
			return errQueueTurnChanged
		}
		backendStopped = true
		return nil
	}
	if _, code, err := env.c.cancel(id, "withdraw while starting"); code != http.StatusOK || err != nil {
		t.Fatalf("cancel: HTTP %d %v", code, err)
	}
	// Consume the cancellation wake and emulate run's wake-driven loop.
	<-env.c.kick
	env.c.step(context.Background())
	if len(env.c.kick) != 0 {
		t.Error("a failed stop woke the scheduler before the next tick")
	}
	for range takeoverStopRetryLimit {
		select {
		case <-env.c.kick:
			env.c.step(context.Background())
		default:
		}
	}
	if len(calls) == 0 {
		t.Fatal("no initial stop request")
	}
	if len(calls) != 1 {
		t.Errorf("before any tick: %d stop requests in %s, want one", len(calls), calls[len(calls)-1].Sub(calls[0]))
	}
	if it := env.c.lookup(id); it.StopRecheckAfter == nil || it.StopRecheckAfter.Before(calls[0].Add(env.c.tick)) {
		t.Errorf("stop retry deadline = %v; want at least one scheduling tick", it.StopRecheckAfter)
	}

	// The backend registers before the next tick. Fresh but early views
	// still must not start a retry.
	backendReady = true
	env.advance(env.c.tick / 2)
	env.c.step(context.Background())
	if backendStopped {
		t.Error("stop retried before its deadline")
	}
	env.advance(env.c.tick / 2)
	env.c.step(context.Background())
	if it := env.c.lookup(id); !backendStopped || len(calls) != 2 || !it.TakeoverStopAccepted ||
		it.CancelStopPending || it.Status != queueStatusCancelled {
		t.Fatalf("cancelled backend was not stopped at the tick: stopped=%t calls=%d failures=%d pending=%t",
			backendStopped, len(calls), it.TakeoverStopFailures, it.CancelStopPending)
	}
}

func TestQueueCancelHoldsLaneUntilStopSettles(t *testing.T) {
	for _, outcome := range []string{"accepted", "exhausted", "already_stopping"} {
		t.Run(outcome, func(t *testing.T) {
			env := newQCEnv(t, t.TempDir())
			id := env.mustEnqueue("running order")
			env.c.step(context.Background())
			active := env.c.lookup(id)
			follow := env.mustEnqueue("successor")
			calls := 0
			env.c.stopTurn = func(_ context.Context, _ string, _ queueStopRequest) error {
				calls++
				switch {
				case outcome == "already_stopping":
					return fmt.Errorf("executor: %w", errQueueStopPending)
				case calls == 1 || outcome == "exhausted":
					return errQueueTurnChanged
				default:
					return nil
				}
			}
			if _, code, err := env.c.cancel(id, "cancelled before handoff"); code != http.StatusOK || err != nil {
				t.Fatalf("cancel: HTTP %d %v", code, err)
			}
			// A stale idle view cannot release the lane during the
			// first stop request or while waiting for a retry.
			env.idle(qcProject, qcKey)
			env.c.step(context.Background())
			if outcome != "already_stopping" {
				env.c.step(context.Background())
			}
			if calls != 1 || env.status(follow) != queueStatusQueued || len(env.sentIDs()) != 1 {
				t.Fatalf("stop did not reserve the lane: calls=%d dispatched=%v", calls, env.sentIDs())
			}
			if outcome != "already_stopping" {
				env.mu.Lock()
				env.rows[qcProject+"\x00"+qcKey] = queueSession{
					Project: qcProject, SessionKey: qcKey, State: "busy", ItemID: id, TurnID: active.TurnID,
				}
				env.mu.Unlock()
				env.advance(env.c.tick + time.Nanosecond)
				env.c.step(context.Background())
			}
			if outcome == "exhausted" {
				env.advance(env.c.tick + time.Nanosecond)
				env.c.step(context.Background())
			}
			it := env.c.lookup(id)
			if outcome == "already_stopping" && (!it.TakeoverStopAccepted || it.TakeoverStopFailures != 0 ||
				it.CancelStopPending || it.StopRecheckAfter != nil || it.LastError != "") {
				t.Fatalf("stop already pending was treated as a failure: %+v", it)
			}
			if outcome == "exhausted" && (it.CancelStopPending || it.StopRecheckAfter != nil || it.TakeoverStopFailures != takeoverStopRetryLimit || it.LastError == "") {
				t.Fatalf("exhausted cancel stop retained pending state or lost error audit: %+v", it)
			}
			if it.Status != queueStatusCancelled || takeoverStopNeeded(it) {
				t.Fatalf("stop did not settle: %+v", it)
			}
			env.idle(qcProject, qcKey)
			env.c.step(context.Background())
			if ids := env.sentIDs(); len(ids) != 2 || ids[1] != follow {
				t.Fatalf("successor did not dispatch once lane was released: %v", ids)
			}
		})
	}
}

func TestQueueCancelClearsIntentAfterStartRejection(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("dispatch rejected")
	follow := env.mustEnqueue("successor")
	start := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	env.c.startTurn = func(_ context.Context, _ string, _ queueTurnRequest) (queueTurnReport, int, error) {
		close(start)
		<-release
		return queueTurnReport{}, http.StatusConflict, fmt.Errorf("executor is busy")
	}
	go func() {
		defer close(done)
		env.c.step(context.Background())
	}()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		<-done
	}()
	select {
	case <-start:
	case <-time.After(5 * time.Second):
		t.Fatal("no start request")
	}
	if it, code, err := env.c.cancel(id, "withdraw during dispatch"); code != http.StatusOK ||
		err != nil || !it.CancelStopPending {
		t.Fatalf("cancel did not persist the stop intent: HTTP %d %v %+v", code, err, it)
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("start rejection did not settle")
	}
	restarted := newQCEnv(t, env.c.dir)
	it := restarted.c.lookup(id)
	if it.Status != queueStatusCancelled || it.CancelStopPending || it.StopRecheckAfter != nil {
		t.Fatalf("cancel stop lingered after confirmed rejection: %+v", it)
	}
	restarted.c.step(context.Background())
	if ids := restarted.sentIDs(); len(ids) != 1 || ids[0] != follow {
		t.Fatalf("successor not dispatched after confirmed rejection: %v", ids)
	}
}

func TestQueueCancelRepeatedPatchRequiresReasonAndPreservesTerminalItem(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("cancelled item")
	before := requireQueuePatch(t, env.c, id, setQueueState(queueStatusCancelled, "original"), http.StatusOK)
	path := "/v1/queue/items/" + id
	for _, tc := range []struct {
		name, data string
		want       int
	}{
		{"missing_reason", `{"state":"取消"}`, http.StatusBadRequest},
		{"blank_reason_and_evidence", `{"state":"取消","reason":" ","evidence":[" "]}`, http.StatusBadRequest},
		{"prompt", `{"state":"取消","reason":"x","prompt":"new"}`, http.StatusConflict},
		{"priority", `{"state":"取消","reason":"x","priority":"P0"}`, http.StatusConflict},
		{"board", `{"state":"取消","reason":"x","board":{"name":"A"}}`, http.StatusConflict},
		{"line", `{"state":"取消","reason":"x","line":"next"}`, http.StatusConflict},
		{"due", `{"state":"取消","reason":"x","due":"2026-12-04 12:00"}`, http.StatusConflict},
		{"waits_on", `{"state":"取消","reason":"x","waits_on":["q_other"]}`, http.StatusConflict},
		{"executor", `{"state":"取消","reason":"x","executor":null}`, http.StatusConflict},
		{"pure_retry", `{"state":"取消","reason":"retry"}`, http.StatusOK},
		{"evidence_retry", `{"state":"取消","evidence":["retry"]}`, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := queueCancelHTTP(env.c, http.MethodPatch, path, tc.data)
			if w.Code != tc.want || (tc.want == http.StatusConflict && !strings.Contains(w.Body.String(), "finished items cannot be changed")) {
				t.Fatalf("repeat patch = HTTP %d %s, want %d", w.Code, w.Body, tc.want)
			}
			if after := env.c.lookup(id); after.Revision != before.Revision || after.Reason != before.Reason ||
				after.Status != queueStatusCancelled {
				t.Fatalf("repeat patch changed cancelled state: %+v", after)
			}
		})
	}
}

func TestQueueManualStopCancelsDependencyViaChatOrCard(t *testing.T) {
	for _, action := range []string{"chat", "card"} {
		t.Run(action, func(t *testing.T) {
			env, engine, platform, agent, reports := queueCancelHarness(t)
			id := env.mustEnqueue("dependency", cancelFixtureItem, withWake)
			child := env.mustEnqueue("downstream", cancelFixtureItem, withWake, func(req *queueEnqueueRequest) {
				req.WaitsOn = &queueWaits{IDs: []string{id}}
			})
			env.c.step(context.Background())
			turn := tfNext(t, agent, "dependency")
			awaitQueueCancelReport(t, reports, id, "started")
			if action == "card" {
				engine.executeCardAction("/stop", "", cancelTestKey)
			} else {
				engine.ReceiveMessage(platform, &Message{
					Platform: platform.Name(), SessionKey: cancelTestKey, UserID: "commander",
					Content: "/stop", ReplyCtx: tfContext{"chat", "", "root"},
				})
			}
			tfWait(t, func() bool { return !turn.s.Alive() })
			awaitQueueCancelReport(t, reports, id, "finished")
			item := env.c.lookup(id)
			downstream := env.c.lookup(child)
			if item.Status != queueStatusCancelled || item.Reason != "manual /stop" ||
				downstream.Status != queueStatusQueued || !strings.Contains(downstream.LastError, id+" 已取消") {
				t.Fatalf("%s stop did not propagate cancellation: %+v %+v", action, item, downstream)
			}
			wakes := env.completions()
			if len(wakes) != 1 || !strings.Contains(wakes[0].Prompt, child) ||
				!strings.Contains(wakes[0].Prompt, id+" 已取消") {
				t.Fatalf("want only the downstream notification; got %+v", wakes)
			}
		})
	}
}

func TestQueueCancelConvergesBeforeDispatch(t *testing.T) {
	ctx := context.Background()
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("cancel before dispatch goroutine")
	follow := env.mustEnqueue("successor")
	var dispatch func()
	env.c.spawn = func(fn func()) { dispatch = fn }
	env.c.step(ctx)
	if dispatch == nil {
		t.Fatal("scheduler did not reserve the first dispatch")
	}
	env.c.spawn = func(fn func()) { fn() }
	cancelForObservationTest(t, env, id)
	env.advance(2 * env.c.tick)
	env.c.step(ctx)
	assertCancelHoldsSuccessor(t, env, id, follow)

	dispatch()
	if sent := env.sentIDs(); len(sent) != 0 {
		t.Fatalf("cancelled dispatch sent a start request: %v", sent)
	}
	env.advance(env.c.tick + time.Nanosecond)
	assertCancelReleasesSuccessor(t, env, id, follow)
}

func TestQueueCancelConvergesAfterExecutorLosesTurn(t *testing.T) {
	ctx := context.Background()
	env := newQCEnv(t, t.TempDir())
	id := env.mustEnqueue("running before executor restart")
	env.c.step(ctx)
	follow := env.mustEnqueue("successor")
	calls := 0
	env.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		calls++
		if req.ItemID != id {
			t.Fatalf("stop targeted %s, want %s", req.ItemID, id)
		}
		return errQueueTurnChanged
	}
	cancelForObservationTest(t, env, id)
	env.idle(qcProject, qcKey)
	env.c.step(ctx)
	if it := env.c.lookup(id); calls != 1 || it.TakeoverStopFailures != 1 || it.StopRecheckAfter == nil {
		t.Fatalf("expected a failed first stop with a retry deadline: calls=%d, item=%+v", calls, it)
	}
	fetch := env.c.views
	stale := fetch()
	env.advance(env.c.tick)
	env.c.step(ctx)
	assertCancelHoldsSuccessor(t, env, id, follow)

	env.advance(time.Nanosecond)
	env.c.views = func() map[string]queueView { return stale }
	env.c.step(ctx)
	assertCancelHoldsSuccessor(t, env, id, follow)

	env.c.views = func() map[string]queueView {
		views := fetch()
		view := views[qcLocal]
		// Even a timestamped view cannot attest to absence while disconnected.
		view.Reachable = false
		views[qcLocal] = view
		return views
	}
	env.c.step(ctx)
	assertCancelHoldsSuccessor(t, env, id, follow)

	env.c.views = fetch
	env.busy(qcProject, qcKey, id) // a matching row with no turn ID
	env.c.step(ctx)
	assertCancelHoldsSuccessor(t, env, id, follow)
	env.idle(qcProject, qcKey)
	assertCancelReleasesSuccessor(t, env, id, follow)
	if calls != 1 {
		t.Fatalf("stop resent against an absent or incomplete turn: %d calls", calls)
	}
}

func TestQueueCancelConvergesAfterAmbiguousStart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		err    error
	}{
		{"server error", http.StatusBadGateway, fmt.Errorf("executor unavailable")},
		{"timeout", 0, context.DeadlineExceeded},
		{"missing turn ID", http.StatusAccepted, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newQCEnv(t, t.TempDir())
			id := env.mustEnqueue("uncertain start")
			follow := env.mustEnqueue("successor")
			start, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			startTurn := env.c.startTurn
			env.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
				if req.ItemID != id {
					return startTurn(ctx, instance, req)
				}
				close(start)
				<-release
				return queueTurnReport{}, tc.status, tc.err
			}
			go func() {
				defer close(done)
				env.c.step(ctx)
			}()
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
				<-done
			}()
			select {
			case <-start:
			case <-time.After(5 * time.Second):
				t.Fatal("no start RPC")
			}
			cancelForObservationTest(t, env, id)
			env.advance(2 * env.c.tick)
			env.c.step(ctx)
			assertCancelHoldsSuccessor(t, env, id, follow)
			close(release)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("start RPC did not settle")
			}
			env.c.step(ctx)
			assertCancelHoldsSuccessor(t, env, id, follow)
			env.advance(env.c.tick + time.Nanosecond)
			assertCancelReleasesSuccessor(t, env, id, follow)
		})
	}
}

func TestQueueCancelConvergesAfterLegacyWALReplay(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("known_turn_%t", known), func(t *testing.T) {
			ctx := context.Background()
			env := newQCEnv(t, t.TempDir())
			id := env.mustEnqueue("cancel stored in legacy WAL")
			env.c.step(ctx)
			follow := env.mustEnqueue("successor")
			cancelForObservationTest(t, env, id)

			env.c.mu.Lock()
			legacy := env.c.items[id].clone()
			legacy.StopRecheckAfter = nil
			if known {
				legacy.TakeoverStopFailures = 1
			} else {
				legacy.TurnID = ""
			}
			err := env.c.commitLocked("legacy cancelled turn", legacy)
			env.c.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}

			restarted := newQCEnv(t, env.c.dir)
			if item := restarted.c.lookup(id); !item.CancelStopPending || item.StopRecheckAfter != nil {
				t.Fatalf("test did not replay the legacy stop intent: %+v", item)
			}
			restarted.c.step(ctx)
			assertCancelHoldsSuccessor(t, restarted, id, follow)
			if deadline := restarted.c.lookup(id).StopRecheckAfter; deadline == nil || !deadline.After(restarted.c.now()) {
				t.Fatalf("legacy WAL entry lacks a future observation deadline: %v", deadline)
			}
			// An executor can omit a logical session after deletion. The
			// new snapshot still exposes it for as long as it owns the turn.
			delete(restarted.rows, qcProject+"\x00"+qcKey)
			restarted.advance(restarted.c.tick + time.Nanosecond)
			assertCancelReleasesSuccessor(t, restarted, id, follow)
			replayed := newQCEnv(t, restarted.c.dir)
			if item := replayed.c.lookup(id); item.CancelStopPending || item.StopRecheckAfter != nil ||
				item.Status != queueStatusCancelled || replayed.status(follow) != queueStatusDone {
				t.Fatalf("cancellation convergence did not survive WAL replay: %+v", item)
			}
		})
	}
}

func TestQueueExecutorSnapshotRetainsTurnWithoutLogicalRow(t *testing.T) {
	started := time.Now()
	executor := &queueExecutor{items: map[string]*queueExecution{
		"q_active": {
			request:     queueTurnRequest{ItemID: "q_active", Project: qcProject, SessionKey: qcKey},
			start:       queueTurnReport{TurnID: "t_active", StartedAt: started},
			observation: &queueTurnObservation{lastEventAt: started},
		},
	}}
	server := &APIServer{queueTurns: executor}
	rows := server.queueSessions(qcLocal)
	if len(rows) != 1 {
		t.Fatalf("snapshot lost the executor's turn without a manager row: %+v", rows)
	}
	row := rows[0]
	if row.Instance != qcLocal || row.Project != qcProject || row.SessionKey != qcKey ||
		row.ItemID != "q_active" || row.TurnID != "t_active" || row.State != "busy" || row.TurnSource != "center" ||
		row.TurnStartedAt == nil || !row.TurnStartedAt.Equal(started) || row.LastEventAt == nil || !row.LastEventAt.Equal(started) {
		t.Fatalf("synthetic executor row has incomplete turn identity: %+v", row)
	}
}

func cancelForObservationTest(t *testing.T, env *qcEnv, id string) {
	t.Helper()
	item, code, err := env.c.cancel(id, "withdrawn while executor status is uncertain")
	if code != http.StatusOK || err != nil || !item.CancelStopPending || item.Status != queueStatusCancelled {
		t.Fatalf("cancel failed to persist stop intent: HTTP %d %v %+v", code, err, item)
	}
}

func assertCancelHoldsSuccessor(t *testing.T, env *qcEnv, id, follow string) {
	t.Helper()
	item := env.c.lookup(id)
	if !item.CancelStopPending || env.status(follow) != queueStatusQueued {
		t.Fatalf("lane released before the original turn could be ruled out: pending=%t successor=%s",
			item.CancelStopPending, env.status(follow))
	}
}

func assertCancelReleasesSuccessor(t *testing.T, env *qcEnv, id, follow string) {
	t.Helper()
	env.c.step(context.Background())
	item := env.c.lookup(id)
	if item.Status != queueStatusCancelled || item.CancelStopPending || item.StopRecheckAfter != nil ||
		env.status(follow) != queueStatusRunning {
		t.Fatalf("fresh executor view did not release lane: cancelled status=%s pending=%t successor=%s sent=%v",
			item.Status, item.CancelStopPending, env.status(follow), env.sentIDs())
	}
	env.finish(follow, queueReportDone, "successor completed")
	if env.status(follow) != queueStatusDone {
		t.Fatalf("successor did not complete: %+v", env.c.lookup(follow))
	}
}

func TestQueueCancelRebaseGuards(t *testing.T) {
	t.Run("cancelled item rejects DAG field mutation on repeat cancel", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		id := e.mustEnqueue("cancel-dag-immutable")
		if _, code, err := e.c.cancel(id, "no longer needed"); code != http.StatusOK || err != nil {
			t.Fatalf("initial cancel = HTTP %d %v", code, err)
		}
		stage := queueStageImpl
		if _, code, _ := e.c.patch(id, queuePatchRequest{
			State:  queueStatusCancelled,
			Reason: "retry with stage",
			Stage:  &stage,
		}); code != http.StatusConflict {
			t.Fatalf("repeat cancel with DAG field = HTTP %d, want 409", code)
		}
	})

	t.Run("cancel stop pending blocks new_session enqueue until released", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		id := e.mustEnqueue("running-before-cancel")
		e.c.step(ctx)
		// Even if cached view looks idle, CancelStopPending keeps the lane busy.
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		cancelForObservationTest(t, e, id)

		_, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "new-session-during-cancel",
			Title:          "blocked new session",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run fresh",
			NewSession:     true,
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		})
		if code != http.StatusConflict || err == nil {
			t.Fatalf("new_session enqueue during CancelStopPending = HTTP %d %v, want 409", code, err)
		}

		// Once the cancelled turn finishes reporting, CancelStopPending clears and new_session is admitted.
		active := e.c.lookup(id)
		if _, err := e.c.report(id, "finished", queueTurnReport{
			Status: queueReportFailed, Reason: "stopped", Attempt: active.Attempt, TurnID: active.TurnID,
		}); err != nil {
			t.Fatal(err)
		}
		if _, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "new-session-after-cancel",
			Title:          "admitted new session",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run fresh",
			NewSession:     true,
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		}); code != http.StatusCreated || err != nil {
			t.Fatalf("new_session enqueue after cancel release = HTTP %d %v, want 201", code, err)
		}
	})

	t.Run("cancel on stale unreachable or dispatch_failed turn converges immediately without CancelStopPending", func(t *testing.T) {
		ctx := context.Background()
		// Unreachable past grace: cancel must reconcile stale immediately.
		e1 := newQCEnv(t, t.TempDir())
		id1 := e1.mustEnqueue("stale-unreach-cancel")
		e1.c.step(ctx)
		unreachSince := e1.c.now()
		e1.c.views = func() map[string]queueView {
			return map[string]queueView{
				qcLocal: {Known: true, Reachable: false, UnreachableSince: &unreachSince},
			}
		}
		e1.advance(queueExecutorGrace + time.Second)
		got1, code, err := e1.c.cancel(id1, "host dead")
		if code != http.StatusOK || err != nil || got1.Status != queueStatusCancelled ||
			got1.CancelStopPending || got1.DispatchedAt != nil || got1.TurnID != "" || got1.Attempt != "" {
			t.Fatalf("cancel stale unreachable = HTTP %d %v %+v", code, err, got1)
		}

		// dispatch_failed past timeout: cancel must reconcile stale immediately.
		e2 := newQCEnv(t, t.TempDir())
		id2 := e2.mustEnqueue("stale-dispatch-cancel")
		e2.c.step(ctx)
		e2.c.mu.Lock()
		stuck := e2.c.items[id2].clone()
		stuck.StartedAt = nil
		if err := e2.c.commitLocked("simulate lost start report", stuck); err != nil {
			e2.c.mu.Unlock()
			t.Fatal(err)
		}
		e2.c.mu.Unlock()
		e2.advance(e2.c.dispatchTimeout + time.Second)
		got2, code, err := e2.c.cancel(id2, "dispatch timed out")
		if code != http.StatusOK || err != nil || got2.Status != queueStatusCancelled ||
			got2.CancelStopPending || got2.DispatchedAt != nil || got2.TurnID != "" || got2.Attempt != "" {
			t.Fatalf("cancel stale dispatch_failed = HTTP %d %v %+v", code, err, got2)
		}
	})

	t.Run("cancel stop pending converges when executor becomes unreachable or removed past grace and unblocks cron fallback", func(t *testing.T) {
		for _, mode := range []string{"unreachable", "removed"} {
			t.Run(mode, func(t *testing.T) {
				ctx := context.Background()
				e := newQCEnv(t, t.TempDir())
				// Register both primary (qcLocal) and backup in fleet before enqueue.
				primaryOnline := true
				var unreachSince time.Time
				e.c.views = func() map[string]queueView {
					now := e.c.now()
					out := map[string]queueView{
						"backup": {
							Known:     true,
							Reachable: true,
							FetchedAt: &now,
							Sessions:  []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}},
						},
					}
					if primaryOnline {
						out[qcLocal] = queueView{
							Known:     true,
							Reachable: true,
							FetchedAt: &now,
							Sessions:  []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}},
						}
					} else if mode == "unreachable" {
						out[qcLocal] = queueView{Known: true, Reachable: false, UnreachableSince: &unreachSince}
					}
					return out
				}
				// Enqueue a cron item on primary (qcLocal) and start it.
				it1, code, err := e.c.enqueue(queueEnqueueRequest{
					IdempotencyKey: "cron:patrol:20261212T1700",
					Title:          "patrol 1",
					Line:           "L1",
					Owner:          "o1",
					RegisteredBy:   "b1",
					Prompt:         "run patrol 1",
					Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
				})
				if code != http.StatusCreated || err != nil {
					t.Fatalf("enqueue cron 1 = HTTP %d %v", code, err)
				}
				e.c.step(ctx)
				if e.status(it1.ID) != queueStatusRunning {
					t.Fatalf("cron 1 not running: %s", e.status(it1.ID))
				}

				// Cancel while executor is still online -> enters CancelStopPending.
				cancelled, code, err := e.c.cancel(it1.ID, "operator cancelled cron 1")
				if code != http.StatusOK || err != nil || !cancelled.CancelStopPending {
					t.Fatalf("cancel cron 1 = HTTP %d %v pending=%t", code, err, cancelled.CancelStopPending)
				}

				// Next cron occurrence targets healthy backup instance with the same cron prefix.
				it2, code, err := e.c.enqueue(queueEnqueueRequest{
					IdempotencyKey: "cron:patrol:20261212T1730",
					Title:          "patrol 2",
					Line:           "L1",
					Owner:          "o1",
					RegisteredBy:   "b1",
					Prompt:         "run patrol 2",
					Executor:       &queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey},
				})
				if code != http.StatusCreated || err != nil {
					t.Fatalf("enqueue cron 2 = HTTP %d %v", code, err)
				}

				// Primary now goes unreachable or is removed from fleet; backup stays reachable and idle.
				unreachSince = e.c.now()
				primaryOnline = false

				// Before grace: CancelStopPending must still hold busyCronPrefix and block cron 2.
				e.advance(queueExecutorGrace - time.Second)
				e.c.step(ctx)
				if got := e.c.lookup(it1.ID); !got.CancelStopPending || e.status(it2.ID) != queueStatusQueued {
					t.Fatalf("released before grace (%s): pending=%t cron2=%s", mode, got.CancelStopPending, e.status(it2.ID))
				}

				// Past grace: step() converges CancelStopPending and dispatches cron 2 on backup.
				e.advance(2 * time.Second)
				e.c.step(ctx)
				if got := e.c.lookup(it1.ID); got.CancelStopPending || got.StopRecheckAfter != nil || got.Status != queueStatusCancelled {
					t.Fatalf("did not converge past grace (%s): %+v", mode, got)
				}
				if e.status(it2.ID) != queueStatusRunning {
					t.Fatalf("cron 2 was not unblocked on backup after grace (%s): %s", mode, e.status(it2.ID))
				}
			})
		}
	})

	t.Run("manual stop cancels fallback-enabled running item terminally without switching fallback", func(t *testing.T) {
		ctx := context.Background()
		e := newQCEnv(t, t.TempDir())
		primary := queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey}
		backup := queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey}
		e.c.views = func() map[string]queueView {
			now := e.c.now()
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &now,
					Sessions:  []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}},
				},
				"backup": {
					Known:     true,
					Reachable: true,
					FetchedAt: &now,
					Sessions:  []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}},
				},
			}
		}
		it, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey:    "cron:manual-stop-fb:20261212T1800",
			Title:             "fallback patrol",
			Line:              "L1",
			Owner:             "o1",
			RegisteredBy:      "b1",
			Prompt:            "run patrol",
			Executor:          &primary,
			FallbackExecutors: []queueSource{backup},
		})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue fallback item = HTTP %d %v", code, err)
		}
		e.c.step(ctx)
		active := e.c.lookup(it.ID)
		if active.Status != queueStatusRunning {
			t.Fatalf("fallback item not running: %s", active.Status)
		}
		if _, err := e.c.report(it.ID, "finished", queueTurnReport{
			Status:  queueReportFailed,
			Reason:  queueReasonManualStop,
			Attempt: active.Attempt,
			TurnID:  active.TurnID,
		}); err != nil {
			t.Fatal(err)
		}
		got := e.c.lookup(it.ID)
		if got.Status != queueStatusCancelled || got.Instance != qcLocal || got.FallbackIndex != 0 || len(got.FallbackHistory) != 0 {
			t.Fatalf("manual stop on fallback item switched or failed to cancel terminally: %+v", got)
		}
	})

	t.Run("stopManualInteractiveSession matches queue side session across workspace transitions", func(t *testing.T) {
		const sessKey = "feishu:oc_ws_stop:ou_user"
		cases := []struct {
			name           string
			storedKey      string
			interactiveKey string
			wantStopped    bool
		}{
			{
				name:           "wsA to wsB",
				storedKey:      "wsA:" + sessKey + "#queue:q_side_1",
				interactiveKey: "wsB:" + sessKey,
				wantStopped:    true,
			},
			{
				name:           "wsA to unbound",
				storedKey:      "wsA:" + sessKey + "#queue:q_side_2",
				interactiveKey: sessKey,
				wantStopped:    true,
			},
			{
				name:           "unbound to wsA",
				storedKey:      sessKey + "#queue:q_side_3",
				interactiveKey: "wsA:" + sessKey,
				wantStopped:    true,
			},
			{
				name:           "unrelated session negative control",
				storedKey:      "wsA:feishu:oc_other:ou_user#queue:q_side_4",
				interactiveKey: "wsB:" + sessKey,
				wantStopped:    false,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				eng, _, ag := qxEnv(t)
				as, err := ag.StartSession(context.Background(), "")
				if err != nil {
					t.Fatal(err)
				}
				obs := &queueTurnObservation{}
				state := &interactiveState{
					agentSession: as,
					stopCh:       make(chan struct{}),
					queueTurn:    obs,
				}
				eng.interactiveMu.Lock()
				eng.interactiveStates[tc.storedKey] = state
				eng.interactiveMu.Unlock()

				stopped := eng.stopManualInteractiveSession(sessKey, tc.interactiveKey)
				if stopped != tc.wantStopped {
					t.Fatalf("stopManualInteractiveSession(%q, %q) = %v, want %v", sessKey, tc.interactiveKey, stopped, tc.wantStopped)
				}
				obs.mu.Lock()
				marked := obs.manualStop
				obs.mu.Unlock()
				if tc.wantStopped {
					if !marked {
						t.Fatal("expected queueTurn observation to be marked manualStop")
					}
				} else if marked {
					t.Fatal("unrelated queueTurn observation was unexpectedly marked manualStop")
				}
			})
		}
	})

	t.Run("timed_out_running_turn_still_sends_cancel_stop", func(t *testing.T) {
		ctx := context.Background()
		e := newQCEnv(t, t.TempDir())
		var activeTurnID, activeItemID, attempt string
		last := e.clock
		var stops int
		e.c.views = func() map[string]queueView {
			now := e.c.now()
			row := queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
			if activeTurnID != "" {
				row.State = "busy"
				row.ItemID = activeItemID
				row.TurnID = activeTurnID
				row.Attempt = attempt
				row.LastEventAt = &last
			}
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &now,
					Sessions:  []queueSession{row},
				},
			}
		}
		e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
			if req.ItemID != activeItemID || req.TurnID != activeTurnID || req.Takeover || req.Attempt != attempt || !req.LastEventAt.Equal(last) {
				t.Errorf("unexpected stopTurn req: %+v", req)
			}
			stops++
			return nil
		}

		it, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "timeout-running-cancel-1",
			Title:          "long turn",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run long",
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue = HTTP %d %v", code, err)
		}
		e.c.step(ctx)
		running := e.c.lookup(it.ID)
		if running == nil || running.Status != queueStatusRunning || running.TurnID == "" {
			t.Fatalf("expected running item with TurnID, got %+v", running)
		}
		activeItemID, activeTurnID, attempt = running.ID, running.TurnID, running.Attempt

		// Advance past turnTimeout while the executor is still reachable and
		// reporting the same turn as busy.
		e.advance(e.c.turnTimeout + time.Minute)

		got, code, err := e.c.cancel(it.ID, "stop timed-out running turn")
		if code != http.StatusOK || err != nil {
			t.Fatalf("cancel = HTTP %d %v", code, err)
		}
		if got.Status != queueStatusCancelled || got.OrphanStop == nil || got.CancelStopPending || got.TurnID != activeTurnID {
			t.Fatalf("expected active timed-out turn cancel to use conditional stop with TurnID, got %+v", got)
		}

		e.c.step(ctx)
		if stops != 1 {
			t.Fatalf("expected 1 stopTurn RPC for timed-out running turn, got %d", stops)
		}
		if after := e.c.lookup(it.ID); after == nil || after.CancelStopPending || after.OrphanStop == nil {
			t.Fatalf("expected orphan reservation until disappearance, got %+v", after)
		}
	})
}

func TestQueueCancelWaitingForCronProbe(t *testing.T) {
	for _, mode := range []string{"cancel", "patch"} {
		t.Run(mode, func(t *testing.T) {
			e := offlineCron(t)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			e.c.spawn = func(f func()) { go f() }
			entered := make(chan struct{}, 1)
			cancelSeen := make(chan struct{}, 1)
			release := make(chan struct{})
			released := false
			t.Cleanup(func() {
				if !released {
					close(release)
				}
			})
			e.c.probeCron = func(probeCtx context.Context, _ []queueSource) map[string]queueView {
				entered <- struct{}{}
				<-probeCtx.Done()
				cancelSeen <- struct{}{}
				<-release
				// Even a late successful result must not revive the cancelled item.
				e.setReachable("ser7", true)
				e.setReachable("n239", true)
				return e.c.views()
			}
			res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
			if err != nil || code != http.StatusCreated || res.Error != "" || !e.c.lookup(res.ID).waitingForProbe() {
				t.Fatalf("enqueue cron fallback = HTTP %d err=%v res=%+v", code, err, res)
			}
			id := res.ID
			e.advance(3 * time.Second)
			e.c.step(ctx)
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("cron probe did not start")
			}

			const reason = "cancelled while cron probe in flight"
			var w *httptest.ResponseRecorder
			if mode == "cancel" {
				w = queueCancelHTTP(e.c, http.MethodPost, "/v1/queue/items/"+id+"/cancel", `{"reason":"`+reason+`"}`)
			} else {
				w = queueCancelHTTP(e.c, http.MethodPatch, "/v1/queue/items/"+id, `{"state":"`+queueStatusCancelled+`","reason":"`+reason+`"}`)
			}
			if w.Code != http.StatusOK {
				t.Fatalf("%s cancel = HTTP %d %s", mode, w.Code, w.Body)
			}
			cancelled := e.c.lookup(id)
			if cancelled.Status != queueStatusCancelled || cancelled.Reason != reason ||
				cancelled.CronRetry != nil || cancelled.CancelStopPending {
				t.Fatalf("cancel state = %+v", cancelled)
			}
			select {
			case <-cancelSeen:
			case <-time.After(2 * time.Second):
				t.Fatal("in-flight cron probe context was not cancelled by commitLocked")
			}
			rev := cancelled.Revision
			close(release)
			released = true
			done := make(chan struct{})
			go func() { e.c.cronWG.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("cron probe did not exit after release")
			}
			after := e.c.lookup(id)
			if after.Status != queueStatusCancelled || after.Reason != reason || after.Revision != rev ||
				after.CronRetry != nil || after.CancelStopPending || after.FallbackAlert != "" || len(after.FallbackHistory) != 0 {
				t.Fatalf("late probe result changed cancelled item: %+v", after)
			}
			e.mu.Lock()
			alerts := append([]fbAlert(nil), e.alerts...)
			e.mu.Unlock()
			if len(alerts) != 0 {
				t.Fatalf("late probe triggered %d fallback alert(s): %+v", len(alerts), alerts)
			}
			if len(e.c.cronProbes) != 0 {
				t.Fatalf("cron probe still registered: %d", len(e.c.cronProbes))
			}
			e.c.step(ctx)
			if final := e.c.lookup(id); final.Status != queueStatusCancelled || len(e.sentInstances()) != 0 {
				t.Fatalf("cancelled cron item revived: %+v sent=%v", final, e.sentInstances())
			}
		})
	}
}

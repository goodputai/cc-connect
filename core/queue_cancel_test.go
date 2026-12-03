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
	return env, engine, platform, agent, reports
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
	env.advance(time.Second)
	env.c.step(context.Background())
	if it := env.c.lookup(id); calls != 2 || it.CancelStopPending || !it.TakeoverStopAccepted || it.Status != queueStatusCancelled {
		t.Fatalf("fresh view did not settle the force stop: %d calls, %+v", calls, it)
	}
}

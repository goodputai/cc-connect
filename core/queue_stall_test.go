package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func (e *qcEnv) activityAt(at time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := qcProject + "\x00" + qcKey
	row := e.rows[key]
	row.LastEventAt = &at
	if row.ItemID != "" {
		row.TurnID = "t_" + row.ItemID
	}
	e.rows[key] = row
}

func TestQueueStallWarningAndRecovery(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("running", withWake)
	e.c.step(ctx)
	e.activityAt(e.clock)
	e.advance(11 * time.Minute)
	e.c.step(ctx)
	e.c.step(ctx)
	got := e.c.lookup(id)
	if !got.Stalled || got.LastEventAt == nil || !strings.Contains(got.LastError, "11 分钟无事件") || len(e.completions()) != 1 {
		t.Fatalf("stall warning: %+v, wakes=%d", got, len(e.completions()))
	}

	mux := http.NewServeMux()
	e.c.register(mux)
	var firstID string
	for _, want := range []int{http.StatusCreated, http.StatusOK} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/v1/queue/items", strings.NewReader(
			`{"idempotency_key":"held while stalled","instance":"vps","project":"proj","session_key":"feishu:oc_target:ou_x","prompt":"next"}`)))
		var body struct {
			ID, State, Code string
			Stalled         bool
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if w.Code != want || !body.Stalled || body.Code != "stalled" || body.State != queueStatusQueued {
			t.Fatalf("enqueue: %d %s; want %d with stalled code", w.Code, w.Body.String(), want)
		}
		if item := e.c.lookup(body.ID); item == nil || item.Status != queueStatusQueued {
			t.Fatalf("stalled response did not retain item: %+v", item)
		}
		if firstID != "" && body.ID != firstID {
			t.Fatalf("retry created an extra item: %s vs %s", body.ID, firstID)
		}
		firstID = body.ID
	}

	e.activityAt(e.clock)
	e.c.step(ctx)
	if got := e.c.lookup(id); got.Stalled || got.LastError != "" || len(e.completions()) != 1 {
		t.Fatalf("stall not cleared: %+v, wakes=%d", got, len(e.completions()))
	}
}

func TestQueueEnqueueIgnoresStaleBusySnapshotAfterCompletion(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	e.c.stallAfter = 4 * time.Second
	id := e.mustEnqueue("prior turn")
	e.c.step(context.Background())
	e.activityAt(e.clock)
	e.advance(10 * time.Second)
	if status, err := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Tail: "done"}); status != http.StatusOK || err != nil {
		t.Fatalf("finish: HTTP %d %v", status, err)
	}
	if got := e.c.lookup(id); got.Status != queueStatusDone {
		t.Fatalf("prior item must be complete: %+v", got)
	}
	// The executor snapshot still reports the previous turn as busy.
	next, status := e.enqueue("next turn")
	if status != http.StatusCreated || next.Status != queueStatusQueued || next.Stalled || next.Code != "" {
		t.Fatalf("enqueue with completed turn in fleet snapshot: HTTP %d, %+v; want 201 and queued", status, next)
	}
}

func TestQueueAutoStopsThenHoldsAfterTwoAttempts(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	var stops []queueStopRequest
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		stops = append(stops, req)
		return nil
	}
	id := e.mustEnqueue("stuck", withWake)
	e.c.step(ctx)
	for i := 1; i <= 2; i++ {
		e.activityAt(e.clock)
		e.advance(31 * time.Minute)
		e.c.step(ctx)
		e.c.step(ctx)
		if len(stops) != i {
			t.Fatalf("started %d stop requests, want %d", len(stops), i)
		}
		request := stops[i-1]
		if request.ItemID != id || request.Attempt == "" || request.TurnID == "" {
			t.Fatalf("stop must target the active attempt: %+v", request)
		}
		if i == 2 && request.Attempt == stops[0].Attempt {
			t.Fatalf("stop reused previous attempt: %+v", request)
		}
		if got := e.c.lookup(id); got.Status != queueStatusRunning || got.Attempts != i-1 {
			t.Fatalf("requeued before receiving confirmation: %+v", got)
		}
		body := queueTurnReport{Status: queueReportFailed, TurnID: request.TurnID, Attempt: request.Attempt}
		for n := 0; n < 2; n++ {
			if status, err := e.c.report(id, "finished", body); status != http.StatusOK || err != nil {
				t.Fatalf("finish confirmation: %d %v", status, err)
			}
		}
		if got := e.c.lookup(id); got.Status != queueStatusQueued || got.Executor == nil || got.Attempts != i ||
			got.LastError == "" || got.RetryHeld != (i == 2) {
			t.Fatalf("result after stop %d: %+v", i, got)
		}
		e.idle(qcProject, qcKey)
		e.c.step(ctx)
	}
	if got := e.c.lookup(id); got.Status != queueStatusQueued || !got.RetryHeld || !strings.Contains(got.LastError, "等待负责人") {
		t.Fatalf("automatically started a third attempt: %+v", got)
	}
}

func TestQueueFailedTurnDuringAutoStopPreservesExecutor(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { return nil }
	id := e.mustEnqueue("stopping", withWake)
	e.c.step(context.Background())
	e.activityAt(e.clock)
	e.advance(31 * time.Minute)
	e.c.step(context.Background())
	item := e.c.lookup(id)
	if item.StopRequestedAt == nil {
		t.Fatal("stop was not requested")
	}
	report := queueTurnReport{
		Status: queueReportFailed, Reason: "agent exited during stop", Attempt: item.Attempt, TurnID: item.TurnID,
	}
	if status, err := e.c.report(id, "finished", report); status != http.StatusOK || err != nil {
		t.Fatalf("finish: HTTP %d %v", status, err)
	}
	got := e.c.lookup(id)
	if got.Status != queueStatusQueued || got.Executor == nil || *got.Executor != *item.Executor || got.Attempts != 1 {
		t.Fatalf("auto-stop lost assignment or attempt: %+v", got)
	}
}

func TestQueueAutoStopFailureWarnsOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"request failed", errors.New("stop endpoint unavailable")},
		{"missing finish confirmation", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			requests := 0
			e.c.stopTurn = func(context.Context, string, queueStopRequest) error {
				requests++
				return tc.err
			}
			id := e.mustEnqueue("stuck", withWake)
			e.c.step(ctx)
			e.activityAt(e.clock)
			e.advance(31 * time.Minute)
			e.c.step(ctx)
			e.advance(queueStopWait)
			e.c.step(ctx)
			e.c.step(ctx)
			if got := e.c.lookup(id); got.Status != queueStatusRunning || got.Attempts != 0 ||
				!got.StopFailed || !strings.Contains(got.LastError, "自动停止失败") || requests != 1 || len(e.completions()) != 2 {
				t.Fatalf("stop failure: %+v, stops=%d, wakes=%d", got, requests, len(e.completions()))
			}
		})
	}
}

func TestQueueEnqueueIgnoresSnapshotWithOtherTurnOrOldFetch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stale func(e *qcEnv)
	}{
		{"turn id mismatch", func(e *qcEnv) {
			e.mu.Lock()
			key := qcProject + "\x00" + qcKey
			row := e.rows[key]
			row.TurnID = "t_previous_turn"
			e.rows[key] = row
			e.mu.Unlock()
		}},
		{"fetched before turn start", func(e *qcEnv) {
			orig := e.c.views
			e.c.views = func() map[string]queueView {
				views := orig()
				for k, v := range views {
					old := v.FetchedAt.Add(-time.Hour)
					v.FetchedAt = &old
					views[k] = v
				}
				return views
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			e.c.stallAfter = 4 * time.Second
			e.mustEnqueue("running turn")
			e.c.step(context.Background())
			e.activityAt(e.clock)
			e.advance(10 * time.Second)
			tc.stale(e)
			next, status := e.enqueue("next turn")
			if status != http.StatusCreated || next.Stalled || next.Code != "" {
				t.Fatalf("stale snapshot judged stalled: HTTP %d, %+v", status, next)
			}
		})
	}
}

func TestQueueAutoStopFailureFallsBackToLostFinish(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error {
		return errors.New("stop endpoint unavailable")
	}
	id := e.mustEnqueue("stuck", withWake)
	e.c.step(ctx)
	e.activityAt(e.clock)
	e.advance(31 * time.Minute)
	e.c.step(ctx)
	e.c.step(ctx)
	if got := e.c.lookup(id); !got.StopFailed || got.Status != queueStatusRunning {
		t.Fatalf("precondition: want running with failed stop, got %+v", got)
	}
	// The executor restarts and loses the turn; its finished report never arrives.
	e.idle(qcProject, qcKey)
	for i := 0; i < 5 && e.c.lookup(id).Status == queueStatusRunning; i++ {
		e.advance(time.Minute)
		e.c.step(ctx)
	}
	if got := e.c.lookup(id); got.Status != queueStatusQueued || got.LastError != "lost-finish" {
		t.Fatalf("item stuck after failed stop: %s/%q", got.Status, got.LastError)
	}
}

func TestQueueResumeAfterFailedStopStartsNewEpisode(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	e.c.stallAfter, e.c.stopAfter = 2*time.Minute, 5*time.Minute
	requests := 0
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error {
		requests++
		return errors.New("stop endpoint unavailable")
	}
	id := e.mustEnqueue("stuck", withWake)
	e.c.step(ctx)
	e.activityAt(e.clock)
	e.advance(6 * time.Minute)
	e.c.step(ctx)
	e.c.step(ctx)
	if got := e.c.lookup(id); !got.StopFailed || requests != 1 {
		t.Fatalf("precondition: want failed stop, got %+v stops=%d", got, requests)
	}
	// The turn makes progress again: the failed stop belongs to the old episode.
	e.activityAt(e.clock)
	e.c.step(ctx)
	if got := e.c.lookup(id); got.StopFailed || got.StopRequestedAt != nil || got.Stalled || got.LastError != "" {
		t.Fatalf("failed stop kept after resume: %+v", got)
	}
	// A later stall warns and stops again.
	e.advance(6 * time.Minute)
	e.c.step(ctx)
	e.c.step(ctx)
	if got := e.c.lookup(id); requests != 2 || !got.StopFailed {
		t.Fatalf("second stall not stopped: %+v stops=%d", got, requests)
	}
}

func TestQueueAutoStopRetriesBusyExecutor(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("stuck")
	e.c.step(t.Context())
	e.activityAt(e.clock)
	item := e.c.lookup(id)
	x, state, req := orphanExecutorFixture(t, &stubAgentSession{})
	entry := x.items[req.ItemID]
	entry.request.ItemID, entry.request.Attempt = id, item.Attempt
	entry.start.TurnID, entry.observation.lastEventAt = item.TurnID, e.clock
	x.items = map[string]*queueExecution{id: entry}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var stop queueStopRequest
		if !decodeQueueJSON(w, r, &stop) {
			return
		}
		stop.ItemID = id
		code, err := x.stop(r.Context(), stop)
		if err != nil {
			queueHTTPError(w, code, err)
			return
		}
		w.WriteHeader(code)
	}))
	defer srv.Close()
	remote := queueRemote{url: srv.URL, client: srv.Client()}
	var stops []queueStopRequest
	e.c.stopTurn = func(ctx context.Context, _ string, stop queueStopRequest) error {
		stops = append(stops, stop)
		return remote.stopTurn(ctx, stop)
	}

	e.advance(31 * time.Minute)
	entry.engine.interactiveMu.Lock()
	e.c.step(t.Context())
	entry.engine.interactiveMu.Unlock()
	if got := e.c.lookup(id); len(stops) != 1 || got.StopRequestedAt != nil || got.StopRecheckAfter != nil || got.StopFailed || state.isStopped() {
		t.Fatalf("transient contention lost stop eligibility: %+v, stops=%v", got, stops)
	}
	e.advance(queueStopWait)
	e.c.step(t.Context())
	if got := e.c.lookup(id); len(stops) != 2 || stops[0] != stops[1] || got.StopRequestedAt == nil || got.StopFailed || !state.isStopped() {
		t.Fatalf("no matching retry after contention: %+v, stops=%v", got, stops)
	}
}

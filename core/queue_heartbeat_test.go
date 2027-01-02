package core

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestQueueHeartbeatKeepsLongTurn(t *testing.T) {
	for _, mode := range []string{"current", "legacy executor"} {
		t.Run(mode, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			id := e.mustEnqueue("long", withWake)
			e.c.step(t.Context())
			it := e.c.lookup(id)
			e.c.stopTurn = func(context.Context, string, queueStopRequest) error {
				t.Fatal("stopped an active turn")
				return nil
			}
			row := e.rows[orphanLane]
			row.TurnID = it.TurnID
			if mode == "current" {
				row.Attempt = it.Attempt
			}
			for _, age := range []time.Duration{59 * time.Minute, time.Hour, 75 * time.Minute, 4*time.Hour - time.Nanosecond} {
				e.clock = it.StartedAt.Add(age)
				last := e.clock.Add(-time.Minute)
				row.LastEventAt = &last
				e.rows[orphanLane] = row
				e.c.step(t.Context())
				got := e.c.lookup(id)
				if got.Status != queueStatusRunning || got.OrphanStop != nil || got.LastError != "" ||
					got.Executor == nil || *got.Executor != *it.Executor || got.Attempt != it.Attempt || got.TurnID != it.TurnID ||
					!got.StartedAt.Equal(*it.StartedAt) || len(e.sent) != 1 || len(e.completions()) != 0 {
					t.Fatalf("%v: active turn lost or scheduled for recovery: %+v", age, got)
				}
			}
			done := queueTurnReport{Attempt: it.Attempt, TurnID: it.TurnID, Status: queueReportDone, Tail: "completed"}
			for range 2 {
				if status, err := e.c.report(id, "finished", done); err != nil || status != http.StatusOK {
					t.Fatal(status, err)
				}
			}
			if e.status(id) != queueStatusDone || len(e.completions()) != 1 {
				t.Fatal("expected exactly one completion")
			}
		})
	}
}

func TestQueueHeartbeatBeforeScheduler(t *testing.T) {
	e, it, req := orphanFixture(t)
	e.activityAt(e.clock)
	req.LastEventAt = e.clock
	if _, code := e.enqueue("side", func(r *queueEnqueueRequest) { r.NewSession = true }); code != http.StatusConflict {
		t.Fatalf("side order claimed a live turn: %d", code)
	}
	if _, code, _ := e.c.orphanStop(it.ID, req); code != http.StatusConflict || e.c.lookup(it.ID).OrphanStop != nil {
		t.Fatalf("active turn treated as orphan: %d", code)
	}
	if got, code, err := e.c.cancel(it.ID, "withdraw"); err != nil || code != http.StatusOK ||
		got.Status != queueStatusCancelled || got.OrphanStop == nil || got.CancelStopPending {
		t.Fatal("explicit cancellation must retain conditional stop", code, err)
	}
}

func TestQueueHeartbeatExpiry(t *testing.T) {
	for _, tc := range []struct {
		name       string
		age, quiet time.Duration
	}{
		{"silence", 75 * time.Minute, 15*time.Minute + time.Nanosecond},
		{"hard limit", 4 * time.Hour, 0},
		{"past hard limit", 4*time.Hour + time.Minute, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, it, req := orphanFixture(t)
			e.clock = it.StartedAt.Add(tc.age)
			req.LastEventAt = e.clock.Add(-tc.quiet)
			e.activityAt(req.LastEventAt)
			calls := 0
			e.c.stopTurn = func(_ context.Context, instance string, r queueStopRequest) error {
				calls++
				if instance != it.Instance || r != req {
					t.Fatalf("wrong stop: %+v", r)
				}
				return nil
			}
			e.c.step(t.Context())
			if got := e.c.lookup(it.ID); got.OrphanStop == nil || !got.hasDispatchedTurn() || calls != 0 ||
				!strings.HasPrefix(got.LastError, "timed_out:") {
				t.Fatal("timeout must journal before stopping or releasing", got, calls)
			}
			e.c.step(t.Context())
			if calls != 1 || e.status(it.ID) != queueStatusRunning {
				t.Fatal("stop acceptance cannot release ownership", calls)
			}
			e.advance(time.Second)
			e.idle(qcProject, qcKey)
			e.c.step(t.Context())
			if got := e.c.lookup(it.ID); got.Status != queueStatusQueued || got.Executor != nil || got.OrphanStop != nil ||
				!strings.HasPrefix(got.LastError, "timed_out:") {
				t.Fatalf("timeout not closed after exit: %+v", got)
			}
		})
	}
}

func TestQueueHeartbeatIdleWithoutReceipt(t *testing.T) {
	e, it, _ := orphanFixture(t)
	e.advance(15 * time.Minute)
	e.idle(qcProject, qcKey)
	e.c.step(t.Context())
	if got := e.c.lookup(it.ID); got.Status != queueStatusQueued || got.LastError != "lost-finish" || got.Executor != nil || got.OrphanStop != nil {
		t.Fatalf("missing receipt: %+v", got)
	}
}

func TestQueueHeartbeatSilenceBoundary(t *testing.T) {
	e, it, _ := orphanFixture(t)
	e.activityAt(e.clock)
	e.advance(15 * time.Minute)
	e.c.step(t.Context())
	if got := e.c.lookup(it.ID); got.Revision != it.Revision || got.OrphanStop != nil || len(e.completions()) != 0 {
		t.Fatalf("renewal at threshold must be read-only: %+v", got)
	}
	e.advance(time.Nanosecond)
	e.c.step(t.Context())
	if got := e.c.lookup(it.ID); got.OrphanStop == nil || !strings.HasPrefix(got.LastError, "timed_out:") {
		t.Fatal("stopped heartbeat never expired", got)
	}
}

func TestQueueHeartbeatReplayAndLostPoll(t *testing.T) {
	e, it, _ := orphanFixture(t)
	replay := newQCEnv(t, e.c.dir)
	replay.clock = e.clock.Add(15 * time.Minute)
	live := replay.c.views
	v := queueView{Known: true}
	replay.c.views = func() map[string]queueView { return map[string]queueView{qcLocal: v} }
	replay.c.step(t.Context()) // fleet warming up
	since := replay.clock
	v.UnreachableSince = &since
	replay.advance(queueExecutorGrace - time.Second)
	replay.c.step(t.Context())
	replay.c.views = live
	replay.rows[orphanLane] = e.rows[orphanLane]
	replay.activityAt(replay.clock)
	replay.c.step(t.Context())
	if got := replay.c.lookup(it.ID); got.Revision != it.Revision || !got.hasDispatchedTurn() || len(replay.sent) != 0 {
		t.Fatal("first successful poll lost the original owner", got)
	}
	replay.c.views = func() map[string]queueView { return map[string]queueView{qcLocal: v} }
	replay.advance(time.Second)
	replay.c.step(t.Context())
	if got := replay.c.lookup(it.ID); got.LastError != "lost-finish: executor unreachable" || got.Executor != nil {
		t.Fatal("disconnect grace was extended", got)
	}
}

func TestQueueHeartbeatRequiresCurrentTurn(t *testing.T) {
	e, it, _ := orphanFixture(t)
	e.activityAt(e.clock)
	view := e.c.views()[it.Instance]
	for _, field := range []string{"item", "turn", "attempt", "finished", "stopping", "stale", "missing", "future"} {
		t.Run(field, func(t *testing.T) {
			v := view
			row := e.rows[orphanLane]
			switch field {
			case "item":
				row.ItemID = "previous"
			case "turn":
				row.TurnID = "previous"
			case "attempt":
				row.Attempt = "previous"
			case "finished":
				row.Finished = true
			case "stopping":
				row.StopStarted = true
			case "stale":
				stale := e.clock.Add(-queueHTTPTimeout - time.Second)
				v.FetchedAt = &stale
			case "missing":
				row.LastEventAt = nil
			case "future":
				later := e.clock.Add(time.Second)
				row.LastEventAt = &later
			}
			v.Sessions = []queueSession{row}
			if !e.c.turnTimedOut(it, v, e.clock) {
				t.Fatal("invalid heartbeat renewed a turn")
			}
			if _, ok := e.c.orphanCandidate(it, v, e.clock); ok && !row.StopStarted {
				t.Fatal("invalid observation authorized recovery")
			}
		})
	}
}

func TestQueueHeartbeatConfig(t *testing.T) {
	for _, tc := range []struct{ silence, hard, invalid string }{
		{"0s", "", "idle_silence_threshold"}, {"bad", "", "idle_silence_threshold"},
		{"", "59m", "hard_turn_timeout"}, {"", "bad", "hard_turn_timeout"},
		{"2m", "90m", ""},
	} {
		cfg := QueueCenterConfig{Instance: qcLocal, Address: "127.0.0.1:0",
			IdleSilenceThreshold: tc.silence, HardTurnTimeout: tc.hard}
		api := &APIServer{}
		t.Cleanup(api.Stop)
		dir := t.TempDir()
		store := filepath.Join(dir, "queue")
		if tc.invalid != "" {
			// Opening a legacy store migrates it, even on a failed startup.
			if err := os.Mkdir(store, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(store, "state.json"), []byte(`{"items":[]}`), 0600); err != nil {
				t.Fatal(err)
			}
			const archived = `{"id":"q_old","seq":1,"status":"done","kind":"order","tail":"old"}`
			if err := os.WriteFile(filepath.Join(store, "archive-1.jsonl"), []byte(archived+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		err := api.StartQueueCenter(cfg, dir)
		if tc.invalid != "" {
			if err == nil || !strings.Contains(err.Error(), tc.invalid) {
				t.Fatalf("invalid setting %s: %v", tc.invalid, err)
			}
			files, err := os.ReadDir(store)
			if err != nil || len(files) != 2 || files[0].Name() != "archive-1.jsonl" || files[1].Name() != "state.json" {
				t.Errorf("invalid %s changed legacy store: %v %v", tc.invalid, files, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		e, it, _ := orphanFixture(t)
		for _, tc := range []struct {
			age, quiet time.Duration
			expired    bool
		}{
			{75 * time.Minute, 2 * time.Minute, false},
			{75 * time.Minute, 2*time.Minute + time.Second, true},
			{90 * time.Minute, time.Second, true},
		} {
			e.clock = it.StartedAt.Add(tc.age)
			e.activityAt(e.clock.Add(-tc.quiet))
			if got := api.queueCenter.turnTimedOut(it, e.c.views()[qcLocal], e.clock); got != tc.expired {
				t.Errorf("age %v quiet %v expired=%v", tc.age, tc.quiet, got)
			}
		}
	}
}

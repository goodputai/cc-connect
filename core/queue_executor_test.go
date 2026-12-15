package core

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestQueueExecutorRejectsStopAlreadyStarted(t *testing.T) {
	at := time.Now()
	x := &queueExecutor{items: map[string]*queueExecution{"q_test": {
		request:     queueTurnRequest{Attempt: "attempt"},
		start:       queueTurnReport{TurnID: "turn"},
		observation: &queueTurnObservation{lastEventAt: at, stopStarted: true},
	}}}
	req := queueStopRequest{ItemID: "q_test", Attempt: "attempt", TurnID: "turn", LastEventAt: at}
	if code, err := x.stop(context.Background(), req); code != http.StatusConflict || !errors.Is(err, errQueueStopPending) {
		t.Fatalf("duplicate stop = HTTP %d %v; want 409 while prior stop is running", code, err)
	}
}

type qxReport struct {
	item, event string
	body        queueTurnReport
}

func qxEnv(t *testing.T) (*Engine, *tqPlatform, *tfAgent) {
	t.Helper()
	p := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
	a := &tfAgent{started: make(chan tfStart, 32)}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	t.Cleanup(func() { _ = e.Stop() })
	return e, p, a
}

func qxIdle(t *testing.T, e *Engine, key string) {
	t.Helper()
	tfWait(t, func() bool { return e.queueSessionSnapshot()[key].State == "idle" })
}

// The executor opens a turn only on an idle session (202), answers 409 while
// that turn runs, and reports started/finished until the center acknowledges.
// Negative controls: drop the busy checks in accept (x.items scan and
// active.TryLock) and the second item gets 202 on a busy session; make
// reportUntilAcknowledged give up on the first error and the item is dropped
// before it is reported, so the repeat accept no longer returns the same turn.
func TestQueueExecutorTurnLifecycle(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, a, "MAIN").s.finish("MAIN-DONE")
	qxIdle(t, e, key)

	var mu sync.Mutex
	failures := 2
	reports := make(chan qxReport, 8)
	report := func(_ context.Context, item, event string, body queueTurnReport) error {
		mu.Lock()
		defer mu.Unlock()
		if event == "started" && failures > 0 {
			failures--
			return errors.New("center down")
		}
		reports <- qxReport{item, event, body}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx, report)
	x.halt = func(string) (bool, error) { return false, nil }

	first := queueTurnRequest{ItemID: "q_1", Project: "test", SessionKey: key, Prompt: "ORDER-ONE"}
	start, code, err := x.accept(first)
	if code != http.StatusAccepted || err != nil || start.TurnID == "" {
		t.Fatalf("accept idle = %d %v %+v", code, err, start)
	}
	turn := tfNext(t, a, "ORDER-ONE")
	if again, code, _ := x.accept(first); code != http.StatusAccepted || again.TurnID != start.TurnID {
		t.Fatalf("repeat accept = %d %+v; want same turn", code, again)
	}
	second := queueTurnRequest{ItemID: "q_2", Project: "test", SessionKey: key, Prompt: "ORDER-TWO"}
	if _, code, _ := x.accept(second); code != http.StatusConflict {
		t.Fatalf("accept busy = %d; want 409", code)
	}
	if got := <-reports; got.event != "started" || got.item != "q_1" || got.body.TurnID != start.TurnID {
		t.Fatalf("first report = %+v", got)
	}
	rows := x.api.queueSessions("henry")
	if len(rows) != 1 || rows[0].State != "busy" || rows[0].ItemID != "q_1" {
		t.Fatalf("sessions while running = %+v", rows)
	}
	turn.s.finish("ORDER-ONE-DONE")
	got := <-reports
	if got.event != "finished" || got.body.Status != "done" || !strings.Contains(got.body.Tail, "ORDER-ONE-DONE") {
		t.Fatalf("finished report = %+v", got)
	}
	tfWait(t, func() bool {
		_, code, _ := x.accept(second)
		return code == http.StatusAccepted
	})
	tfNext(t, a, "ORDER-TWO").s.finish("ORDER-TWO-DONE")
	if got := <-reports; got.event != "started" || got.item != "q_2" {
		t.Fatalf("second started = %+v", got)
	}
	if got := <-reports; got.event != "finished" || got.item != "q_2" {
		t.Fatalf("second finished = %+v", got)
	}
	// Let the turn's session save land before TempDir cleanup.
	qxIdle(t, e, key)
	tfWait(t, func() bool { x.mu.Lock(); defer x.mu.Unlock(); return len(x.items) == 0 })
}

// Negative control: remove the halt or session lookup in accept and these
// requests start a turn (202) instead of being rejected.
func TestQueueExecutorRejects(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, a, "MAIN").s.finish("MAIN-DONE")
	qxIdle(t, e, key)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, context.Background(),
		func(context.Context, string, string, queueTurnReport) error { return nil })
	halted := false
	x.halt = func(string) (bool, error) { return halted, nil }
	for _, tc := range []struct {
		name string
		req  queueTurnRequest
		halt bool
		want int
	}{
		{"missing prompt", queueTurnRequest{ItemID: "q", Project: "test", SessionKey: key}, false, http.StatusBadRequest},
		{"unknown project", queueTurnRequest{ItemID: "q", Project: "nope", SessionKey: key, Prompt: "x"}, false, http.StatusNotFound},
		{"unknown session", queueTurnRequest{ItemID: "q", Project: "test", SessionKey: "test:chat:other", Prompt: "x"}, false, http.StatusNotFound},
		{"halted group", queueTurnRequest{ItemID: "q", Project: "test", SessionKey: key, Prompt: "x"}, true, http.StatusLocked},
	} {
		halted = tc.halt
		if _, code, _ := x.accept(tc.req); code != tc.want {
			t.Errorf("%s: got %d; want %d", tc.name, code, tc.want)
		}
	}
}

type failingCancelSession struct {
	stubAgentSession
	closed chan struct{}
}

func (s *failingCancelSession) CancelTurn() error { return errors.New("cancel unsupported") }
func (s *failingCancelSession) Close() error      { close(s.closed); return nil }

// A queue stop whose CancelTurn fails must still close the agent session.
// The executor's match callback has side effects (stopStarted, decision), so
// the fallback must not call it a second time.
// Negative control: re-run match after re-locking and Close is never called.
func TestQueueStopFallsBackToCloseWhenCancelFails(t *testing.T) {
	e := newTestEngine()
	const key = "test:chat:queue"
	sess := &failingCancelSession{closed: make(chan struct{})}
	o := &queueTurnObservation{}
	e.interactiveStates[key] = &interactiveState{agentSession: sess, queueTurn: o}
	calls := 0
	stopDone := make(chan struct{})
	ok := e.stopInteractiveSessionMatching(key, true, func(state *interactiveState) bool {
		calls++
		return calls == 1 && state.queueTurn == o
	}, func() { close(stopDone) })
	if !ok || calls != 1 {
		t.Fatalf("stop = %v, match calls = %d; want true with one match", ok, calls)
	}
	select {
	case <-sess.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("agent session not closed after CancelTurn failed")
	}
	select {
	case <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("stop completion not signalled")
	}
	if _, still := e.interactiveStates[key]; still {
		t.Fatal("interactive state kept after fallback close")
	}
}

func TestQueueExecutorMuteSuppressesPromptAndReply(t *testing.T) {
	engine, platform, agent := qxEnv(t)
	const key = "test:chat:commander"
	engine.ReceiveMessage(platform, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN",
		UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, agent, "MAIN").s.finish("MAIN-DONE")
	qxIdle(t, engine, key)
	platform.clearSent()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reports := make(chan queueTurnReport, 1)
	api := &APIServer{engines: map[string]*Engine{"test": engine}}
	executor := newQueueExecutor(api, ctx, func(_ context.Context, _, event string, body queueTurnReport) error {
		if event == "finished" {
			reports <- body
		}
		return nil
	})
	executor.halt = func(string) (bool, error) { return false, nil }
	// Mute wins even if an HTTP caller explicitly asks for a prompt copy.
	req := queueTurnRequest{ItemID: "q_mute", Project: "test", SessionKey: key, Prompt: "MUTED-PROMPT", Mute: true, Visible: true}
	if _, code, err := executor.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept muted turn = HTTP %d %v", code, err)
	}
	tfNext(t, agent, req.Prompt).s.finish("MUTED-REPLY")
	select {
	case report := <-reports:
		if report.Status != queueReportDone || !strings.Contains(report.Tail, "MUTED-REPLY") {
			t.Fatalf("muted turn result: %+v", report)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("muted turn never reported completion")
	}
	qxIdle(t, engine, key)
	if got := platform.getSent(); len(got) != 0 {
		t.Fatalf("muted turn posted to chat: %q", got)
	}
}

// A center new_per_run turn reserves the primary session but executes on a
// side session. The scheduler considers queued jobs fired, so the handoff
// must work without another message, even when the side turn fails or stops.
func TestQueueExecutorNewSessionDrainsTimers(t *testing.T) {
	for _, exit := range []string{"result", "error", "stop", "concurrent"} {
		t.Run(exit, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			tfSend(e, p.tfPlatform, "", "MAIN")
			main := tfNext(t, a, "MAIN")
			main.s.finish("MAIN-DONE")
			qxIdle(t, e, key)

			finished := make(chan queueTurnReport, 1)
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(),
				func(_ context.Context, _, event string, report queueTurnReport) error {
					if event == "finished" {
						finished <- report
					}
					return nil
				})
			req := queueTurnRequest{ItemID: "q_side", Attempt: "attempt", Project: "test", SessionKey: key, Prompt: "PATROL", NewSession: true}
			start, code, err := x.accept(req)
			if code != http.StatusAccepted || err != nil {
				t.Fatalf("accept: HTTP %d, %v", code, err)
			}
			side := tfNext(t, a, "PATROL")
			if side.s == main.s {
				t.Fatal("expected a separate patrol session")
			}

			store, err := NewTimerStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			scheduler := NewTimerScheduler(store)
			scheduler.RegisterEngine("test", e)
			if err := store.Add(&TimerJob{ID: "first", Project: "test", SessionKey: key, Prompt: "FIRST"}); err != nil {
				t.Fatal(err)
			}
			scheduler.executeJob("first")
			if job := store.Get("first"); !job.Fired || job.LastError != "" {
				t.Fatalf("timer not accepted: %+v", job)
			}
			select {
			case got := <-a.started:
				t.Fatalf("started %q during patrol", got.prompt)
			default:
			}

			want := queueReportDone
			var queued chan error
			switch exit {
			case "concurrent":
				// Race a second timer against the handoff. FIRST is not
				// released until SECOND has joined the same queue.
				queued = make(chan error, 1)
				go func() {
					queued <- e.ExecuteTimerJob(&TimerJob{ID: "second", SessionKey: key, Prompt: "SECOND"})
				}()
				side.s.finish("PATROL-DONE")
			case "result":
				side.s.finish("PATROL-DONE")
			case "error":
				want = queueReportFailed
				side.s.events <- Event{Type: EventError, Error: errors.New("patrol failed")}
			case "stop":
				want = queueReportFailed
				stop := queueStopRequest{ItemID: req.ItemID, Attempt: req.Attempt, TurnID: start.TurnID, LastEventAt: time.Now()}
				if code, err := x.stop(t.Context(), stop); code != http.StatusAccepted || err != nil {
					t.Fatalf("stop: HTTP %d, %v", code, err)
				}
			}

			first := tfNext(t, a, "FIRST")
			if first.s != main.s || side.s.Alive() {
				t.Fatal("timer must resume the original session after the side session closes")
			}
			// The stop acknowledgement waits for runDone. A slow timer must
			// not keep the side turn open or change its result.
			select {
			case report := <-finished:
				if report.Status != want {
					t.Fatalf("side status = %q, want %q", report.Status, want)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("side report blocked behind timer")
			}
			if queued != nil {
				select {
				case err := <-queued:
					if !errors.Is(err, ErrQueuedForBusySession) {
						t.Fatalf("second timer: got %v, want queued", err)
					}
				case <-time.After(4 * time.Second):
					t.Fatal("second timer blocked during handoff")
				}
			}
			first.s.finish("FIRST-DONE")
			if queued != nil {
				second := tfNext(t, a, "SECOND")
				if second.s != main.s {
					t.Fatal("second timer left the original session")
				}
				second.s.finish("SECOND-DONE")
			}
			qxIdle(t, e, key)
			select {
			case got := <-a.started:
				t.Fatalf("duplicate start: %q", got.prompt)
			default:
			}
		})
	}
}

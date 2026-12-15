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

func qxPatrol(t *testing.T, e *Engine, a *tfAgent, key string) (*queueExecutor, tfStart, queueTurnReport, <-chan queueTurnReport) {
	t.Helper()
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
	return x, side, start, finished
}

func qxFireTimer(t *testing.T, e *Engine, key string) {
	t.Helper()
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
}

func qxWaitReported(t *testing.T, x *queueExecutor) {
	t.Helper()
	tfWait(t, func() bool {
		x.mu.Lock()
		defer x.mu.Unlock()
		return len(x.items) == 0
	})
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

			x, side, start, finished := qxPatrol(t, e, a, key)
			if side.s == main.s {
				t.Fatal("expected a separate patrol session")
			}

			qxFireTimer(t, e, key)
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
				stop := queueStopRequest{ItemID: "q_side", Attempt: start.Attempt, TurnID: start.TurnID, LastEventAt: time.Now()}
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
			qxWaitReported(t, x)
			select {
			case got := <-a.started:
				t.Fatalf("duplicate start: %q", got.prompt)
			default:
			}
		})
	}
}

// The old patrol holds s1, not the replacement installed under the same key.
// Exercise both an in-flight second turn (with a clean event stream) and the
// interval between reserving the replacement and starting its backend.
func TestQueueExecutorNewSessionDrainsTimersAfterNew(t *testing.T) {
	for _, phase := range []string{"foreground", "starting"} {
		t.Run(phase, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			tfSend(e, p.tfPlatform, "", "OLD")
			tfNext(t, a, "OLD").s.finish("DONE")
			qxIdle(t, e, key)
			old := e.sessions.LookupActive(key)
			x, side, _, _ := qxPatrol(t, e, a, key)

			msg := &Message{Platform: "test", SessionKey: key, Content: "FOREGROUND", ReplyCtx: tfContext{"chat", "", "root"}}
			e.cmdNew(p, msg, nil)
			current := e.sessions.LookupActive(key)
			if current == old || !old.Busy() {
				t.Fatal("/new did not replace the reserved primary")
			}
			var front tfStart
			if phase == "starting" {
				e.ensureInteractiveStateForQueueing(key, p, msg.ReplyCtx)
				if !current.TryLock() {
					t.Fatal("replacement already busy")
				}
			} else {
				tfSend(e, p.tfPlatform, "", "WARM")
				tfNext(t, a, "WARM").s.finish("READY")
				qxIdle(t, e, key)
				e.ReceiveMessage(p, msg)
				front = tfNext(t, a, "FOREGROUND")
			}
			qxFireTimer(t, e, key)
			side.s.finish("PATROL-DONE")
			qxWaitReported(t, x)
			tfWait(t, func() bool { return !old.Busy() || len(a.started) > 0 })
			if old.Busy() || !current.Busy() || len(old.GetHistory(0)) != 0 || len(a.started) != 0 {
				t.Fatal("old patrol took over the replacement's queue or history")
			}
			e.interactiveMu.Lock()
			state := e.interactiveStates[key]
			e.interactiveMu.Unlock()
			state.mu.Lock()
			pending, reader := len(state.pendingMessages), state.unsolicitedCancel != nil
			state.mu.Unlock()
			if pending != 1 || reader {
				t.Fatalf("replacement pending=%d reader=%t, want one timer and no competing reader", pending, reader)
			}
			if phase == "starting" {
				go e.processInteractiveMessageWith(p, msg, current, a, e.sessions, key, "", key)
				front = tfNext(t, a, "FOREGROUND")
			}
			front.s.finish("FOREGROUND-DONE")
			timer := tfNext(t, a, "FIRST")
			if timer.s != front.s {
				t.Fatal("replacement timer ran on another backend")
			}
			timer.s.finish("TIMER-DONE")
			qxIdle(t, e, key)
			if !tfSaw(p.tfPlatform, "TIMER-DONE") || len(a.started) != 0 {
				t.Fatal("replacement did not complete its own queued turn exactly once")
			}
		})
	}
}

func TestQueueExecutorNewSessionDrainsTimersCold(t *testing.T) {
	for _, name := range []string{"cold", "reaped", "workspace", "cold_timer_only", "reaped_timer_only", "workspace_timer_only"} {
		t.Run(name, func(t *testing.T) {
			mode, onlyTimer := strings.CutSuffix(name, "_timer_only")
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			manager, workspace, stateKey := e.sessions, "", key
			if mode == "workspace" {
				workspace = t.TempDir()
				e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
				e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", workspace)
				ws := e.workspacePool.GetOrCreate(workspace)
				manager = NewSessionManager(filepath.Join(workspace, "sessions.json"))
				a = &tfAgent{started: make(chan tfStart, 8)}
				ws.mu.Lock()
				ws.agent, ws.sessions = a, manager
				ws.mu.Unlock()
				stateKey = workspace + ":" + key
			}
			active := manager.GetOrCreateActive(key)
			if mode == "reaped" {
				e.SetAgentSessionIdleTimeout(time.Hour)
				tfSend(e, p.tfPlatform, "", "BEFORE")
				tfNext(t, a, "BEFORE").s.finish("READY")
				qxIdle(t, e, key)
				e.interactiveMu.Lock()
				idle := e.interactiveStates[key]
				e.interactiveMu.Unlock()
				idle.mu.Lock()
				token := idle.agentSessionIdleToken
				idle.mu.Unlock()
				e.cleanupInteractiveStateForIdleToken(key, idle, token, time.Hour)
				e.interactiveMu.Lock()
				remaining := e.interactiveStates[key]
				e.interactiveMu.Unlock()
				if token == 0 || remaining != nil {
					t.Fatal("idle reaper did not remove the backend")
				}
			}
			x, side, _, _ := qxPatrol(t, e, a, key)
			if !onlyTimer {
				tfSend(e, p.tfPlatform, "", "HUMAN")
			}
			qxFireTimer(t, e, key)
			if len(a.started) != 0 {
				t.Fatal("primary started during patrol")
			}
			side.s.finish("PATROL-DONE")
			qxWaitReported(t, x)
			tfWait(t, func() bool { return !active.Busy() || len(a.started) > 0 })
			if !active.Busy() || tfSaw(p.tfPlatform, "agent session ended") {
				t.Fatalf("placeholder queue lost: %q", p.getSent())
			}
			var main *tfSession
			if !onlyTimer {
				main = tfNext(t, a, "HUMAN").s
				main.finish("HUMAN-DONE")
			}
			timer := tfNext(t, a, "FIRST")
			if timer.s == side.s || (main != nil && timer.s != main) {
				t.Fatal("timer did not run on the primary backend")
			}
			timer.s.finish("TIMER-DONE")
			qxIdle(t, e, key)
			e.interactiveMu.Lock()
			state := e.interactiveStates[stateKey]
			e.interactiveMu.Unlock()
			if state == nil || manager.LookupActive(key) != active || active.Busy() {
				t.Fatal("primary not restored under the original interactive key")
			}
			state.mu.Lock()
			matched := state.logicalSessionID == active.ID && state.workspaceDir == workspace && len(state.pendingMessages) == 0
			state.mu.Unlock()
			if !matched || len(a.started) != 0 || !tfSaw(p.tfPlatform, "TIMER-DONE") || tfSaw(p.tfPlatform, "agent session ended") {
				t.Fatalf("unexpected handoff under %q: %q", stateKey, p.getSent())
			}
			if workspace != "" && e.sessions.LookupActive(key) != nil {
				t.Fatal("workspace turn leaked to global sessions")
			}
		})
	}
}

type qxBlockingStop struct {
	*tqPlatform
	entered, release chan struct{}
}

func (p *qxBlockingStop) Stop() error {
	close(p.entered)
	<-p.release
	return nil
}

func TestQueueExecutorNewSessionDrainsTimersShutdown(t *testing.T) {
	p := &qxBlockingStop{&tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}, make(chan struct{}), make(chan struct{})}
	a := &tfAgent{started: make(chan tfStart, 8)}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	const key = "test:chat:commander"
	tfSend(e, p.tfPlatform, "", "MAIN")
	tfNext(t, a, "MAIN").s.finish("READY")
	qxIdle(t, e, key)
	active := e.sessions.LookupActive(key)
	before := len(active.GetHistory(0))
	x, _, _, _ := qxPatrol(t, e, a, key)
	qxFireTimer(t, e, key)

	// Block the platform shutdown after cancellation, keeping the live
	// primary in the map until the side turn has relinquished it.
	done := make(chan error, 1)
	go func() { done <- e.Stop() }()
	defer func() {
		close(p.release)
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(4 * time.Second):
			t.Error("engine stop blocked")
		}
	}()
	select {
	case <-p.entered:
	case <-time.After(4 * time.Second):
		t.Fatal("platform stop not reached")
	}
	qxWaitReported(t, x)
	tfWait(t, func() bool { return !active.Busy() })
	if e.ctx.Err() == nil || len(active.GetHistory(0)) != before || len(a.started) != 0 {
		t.Fatal("primary timer dispatched during engine stop")
	}
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.pendingMessages) != 1 {
		t.Fatal("shutdown consumed the pending timer")
	}
}

func TestDrainOrphanedQueueOwnership(t *testing.T) {
	for _, tc := range []string{"logical_mismatch", "deleted_session", "empty", "stopped", "canceled", "dead"} {
		t.Run(tc, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			session := e.sessions.GetOrCreateActive(key)
			if !session.TryLock() {
				t.Fatal("primary busy")
			}
			e.ensureInteractiveStateForQueueing(key, p, nil)
			state := e.interactiveStates[key]
			if tc != "empty" {
				qxFireTimer(t, e, key)
			}
			switch tc {
			case "logical_mismatch":
				state.logicalSessionID = "foreign"
			case "deleted_session":
				if !e.sessions.DeleteByID(session.ID) || e.sessions.KeyForSession(session.ID) != "" {
					t.Fatal("old session still routed")
				}
				replacement := e.sessions.GetOrCreateActive(key)
				if replacement == session || !replacement.TryLock() {
					t.Fatal("replacement not reserved")
				}
				defer replacement.Unlock()
			case "stopped":
				state.markStopped()
			case "canceled":
				e.cancel()
			case "dead":
				state.placeholder = false
			}
			done := make(chan struct{})
			go func() {
				e.drainOrphanedQueue(session, e.sessions, key, a, "")
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Fatal("orphaned queue did not release the primary")
			}
			if session.Busy() || len(a.started) != 0 {
				t.Fatal("unexpected start or leaked reservation")
			}
			if tc == "empty" {
				if e.interactiveStates[key] != nil {
					t.Fatal("empty placeholder left in map")
				}
				return
			}
			dropped := tfSaw(p.tfPlatform, "agent session ended")
			if dropped != (tc == "dead") || (len(state.pendingMessages) == 0) != dropped {
				t.Fatalf("pending=%d dropped=%t", len(state.pendingMessages), dropped)
			}
		})
	}
}

func TestDrainOrphanedQueueReplacedBeforeStart(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	session := e.sessions.GetOrCreateActive(key)
	e.ensureInteractiveStateForQueueing(key, p, nil)
	old := e.interactiveStates[key]
	e.cleanupInteractiveState(key)
	e.ensureInteractiveStateForQueueing(key, p, nil)
	current := e.interactiveStates[key]
	// A lifecycle command replaced the state without changing the logical
	// session. The already dequeued input may not adopt this new generation.
	if !session.TryLock() {
		t.Fatal("primary busy")
	}
	msg := &Message{SessionKey: key, Platform: p.Name(), Content: "STALE", queuePlaceholder: old}
	e.processInteractiveMessageWith(p, msg, session, a, e.sessions, key, "", key)
	onDisk := NewSessionManager(e.sessions.StorePath()).LookupActive(key)
	if onDisk == nil || onDisk.HistoryLen() != 0 || session.HistoryAddedCount() != 0 || session.Busy() ||
		e.interactiveStates[key] != current || a.count.Load() != 0 || len(p.getSent()) != 0 {
		t.Fatalf("stale dequeue affected replacement or history: %+v", session.GetHistory(0))
	}
}

func TestDrainPendingMessagesCancellation(t *testing.T) {
	const key = "test:chat:commander"
	t.Run("send_result", func(t *testing.T) {
		e, p, _ := qxEnv(t)
		session := e.sessions.GetOrCreateActive(key)
		backend := newDrainTestSession("primary", "UNEXPECTED")
		state := &interactiveState{agentSession: backend, platform: p, pendingMessages: []queuedMessage{{platform: p, content: "TAIL"}}}
		// A live receiver makes the send result win deterministically over
		// ctx.Done. Exercise the actual sending goroutine, not a mock error.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		sender := &Engine{ctx: ctx}
		send := make(chan error, 1)
		go func() { send <- sender.sendQueuedInput(state, backend, queuedMessage{}, "FIRST") }()
		e.SetEventIdleTimeout(2 * time.Second)
		e.processInteractiveEvents(state, session, e.sessions, key, "", time.Now(), nil, send, nil)
		if len(send) != 0 || len(backend.events) != 0 || !state.eventsNeedResync || len(state.pendingMessages) != 1 || len(p.getSent()) != 0 {
			t.Fatalf("shutdown result: resync=%t pending=%d replies=%q", state.eventsNeedResync, len(state.pendingMessages), p.getSent())
		}
	})
	for _, stage := range []string{"resume", "fresh_fallback", "late_success", "validate"} {
		t.Run(stage, func(t *testing.T) {
			e, p, _ := qxEnv(t)
			session := e.sessions.GetOrCreateActive(key)
			session.SetAgentSessionID("saved", "test")
			e.sessions.Save()
			if !session.TryLock() {
				t.Fatal("primary busy")
			}
			e.ensureInteractiveStateForQueueing(key, p, nil)
			state := e.interactiveStates[key]
			state.pendingMessages = []queuedMessage{{platform: p, content: "TAIL"}}
			entered := make(chan struct{})
			a := &validatingAgent{}
			calls := 0
			a.validateFunc = func(ctx context.Context, id string) bool {
				if stage != "validate" {
					return true
				}
				close(entered)
				<-ctx.Done()
				return false
			}
			late := newControllableSession("late")
			a.startSessionFn = func(ctx context.Context, id string) (AgentSession, error) {
				calls++
				if stage == "fresh_fallback" && calls == 1 {
					return nil, errors.New("real resume failure")
				}
				if stage != "validate" && (calls == 1 || stage == "fresh_fallback") {
					close(entered)
				}
				<-ctx.Done()
				if stage == "late_success" {
					return late, nil
				}
				return nil, ctx.Err()
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				msg := &Message{SessionKey: key, Content: "COLD", queuePlaceholder: state}
				e.processInteractiveMessageWith(p, msg, session, a, e.sessions, key, "", key)
			}()
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("start not reached")
			}
			markers, _ := filepath.Glob(filepath.Join(e.restartNoticeDir(), "*.json"))
			e.cancel()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("canceled start stuck")
			}
			wantCalls, wantID := 1, "saved"
			if stage == "validate" {
				wantCalls = 0
			}
			if stage == "fresh_fallback" {
				wantCalls, wantID = 2, ""
			}
			stored := NewSessionManager(e.sessions.StorePath()).LookupActive(key)
			if calls != wantCalls || session.GetAgentSessionID() != wantID || stored == nil || stored.GetAgentSessionID() != wantID ||
				session.HistoryAddedCount() != 0 || len(markers) != 0 || len(p.getSent()) != 0 || session.Busy() ||
				e.interactiveStates[key] != state || len(state.pendingMessages) != 1 || (stage == "late_success" && late.Alive()) {
				t.Fatalf("canceled start calls=%d id=%q history=%d markers=%d replies=%q", calls, session.GetAgentSessionID(), session.HistoryLen(), len(markers), p.getSent())
			}
		})
	}
	for _, stage := range []string{"before_dequeue", "after_dequeue"} {
		t.Run(stage, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			session := e.sessions.GetOrCreateActive(key)
			if !session.TryLock() {
				t.Fatal("primary busy")
			}
			backend := newDrainTestSession("primary", "UNEXPECTED")
			state := &interactiveState{agentSession: backend,
				pendingMessages: []queuedMessage{{platform: p, userID: "timer", content: "FIRST"}}}
			if stage == "before_dequeue" {
				e.cancel()
			} else {
				// Deterministically cancel after the pop but before sending.
				state.agentSessionIdleCancel = e.cancel
			}
			if !e.drainPendingMessages(state, session, e.sessions, key) {
				session.Unlock()
			}
			e.stopUnsolicitedReader(state)
			if len(session.GetHistory(0)) != 0 || len(backend.events) != 0 || len(a.started) != 0 {
				t.Fatal("canceled timer reached history or backend")
			}
			if stage == "before_dequeue" && len(state.pendingMessages) != 1 {
				t.Fatal("canceled drain dequeued a timer")
			}
		})
	}
}

func TestProcessRotationFailureQueuePlaceholder(t *testing.T) {
	const route = "test:chat:commander"
	for _, phase := range []string{"workspace", "replaced", "rebound"} {
		t.Run(phase, func(t *testing.T) {
			e, p, global := qxEnv(t)
			e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
			dir := t.TempDir()
			key := dir + ":" + route
			sm := NewSessionManager(filepath.Join(dir, "sessions.json"))
			a := &tfAgent{started: make(chan tfStart, 4)}
			ws := e.workspacePool.GetOrCreate(dir)
			ws.mu.Lock()
			ws.agent, ws.sessions = a, sm
			ws.mu.Unlock()
			e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", dir)
			session := sm.GetOrCreateActive(route)
			if !session.TryLock() {
				t.Fatal("primary busy")
			}
			e.ensureInteractiveStateForQueueing(key, p, nil)
			state := e.interactiveStates[key]
			if err := e.ExecuteTimerJob(&TimerJob{ID: "late", SessionKey: route, Prompt: "LATE"}); !errors.Is(err, ErrQueuedForBusySession) {
				t.Fatalf("late timer: %v", err)
			}
			if phase == "replaced" {
				// The release check found work, then the original placeholder
				// was replaced before the asynchronous continuation ran.
				current := &interactiveState{placeholder: true, platform: p}
				e.interactiveStates[key] = current
				done := make(chan bool, 1)
				go func() { done <- e.processRotationFailureQueue(state, session, sm, key) }()
				select {
				case took := <-done:
					if !took {
						session.Unlock()
					}
				case start := <-a.started:
					start.s.finish("UNEXPECTED")
					<-done
					t.Fatal("stale queue started on replacement")
				case <-time.After(3 * time.Second):
					t.Fatal("replacement check stuck")
				}
				if e.interactiveStates[key] != current || session.HistoryAddedCount() != 0 || session.Busy() {
					t.Fatal("replacement modified")
				}
				return
			}
			if phase == "rebound" {
				other := t.TempDir()
				foreign := e.workspacePool.GetOrCreate(other)
				foreign.mu.Lock()
				foreign.agent, foreign.sessions = global, e.sessions
				foreign.mu.Unlock()
				e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", other)
			}
			e.releaseRotationReservation(session, sm, key)
			select {
			case start := <-global.started:
				start.s.finish("WRONG")
				t.Fatal("late timer followed new binding")
			case start := <-a.started:
				if !strings.Contains(start.prompt, "LATE") {
					t.Fatalf("unexpected input %q", start.prompt)
				}
				start.s.finish("DONE")
			case <-time.After(3 * time.Second):
				t.Fatal("late timer never started")
			}
			tfWait(t, func() bool { return !session.Busy() })
			e.interactiveMu.Lock()
			got := e.interactiveStates[key]
			e.interactiveMu.Unlock()
			if got == nil {
				t.Fatal("missing primary")
			}
			got.mu.Lock()
			valid := got.workspaceDir == dir && got.agent == a && got.logicalSessionID == session.ID
			got.mu.Unlock()
			if !valid || len(a.started) != 0 {
				t.Fatalf("late timer lost original workspace %q", dir)
			}
		})
	}
}

func TestDrainOrphanedQueueTopicIdle(t *testing.T) {
	for _, tc := range []string{"empty", "missing", "stopped", "switched", "foreign", "rotation_failure"} {
		t.Run(tc, func(t *testing.T) {
			e, p, a := qxEnv(t)
			key := "test:chat:thread:one"
			if tc == "rotation_failure" {
				key = "missing:chat:thread:one"
			}
			session := e.sessions.GetOrCreateActive(key)
			if !session.TryLock() {
				t.Fatal("primary busy")
			}
			g := &topicGroup{limit: 1, running: map[string]*topicRun{key: {}}, waiting: map[string][]topicEnvelope{}}
			e.topicGroups = map[string]*topicGroup{"g": g}
			if tc != "missing" && tc != "rotation_failure" {
				e.ensureInteractiveStateForQueueing(key, p, nil)
				switch tc {
				case "stopped":
					e.interactiveStates[key].markStopped()
				case "foreign":
					e.interactiveStates[key].logicalSessionID = "foreign"
				case "switched":
					e.sessions.NewSession(key, "next")
				}
			}
			if tc == "rotation_failure" {
				if _, err := e.sessions.PrepareRotation(key, session.ID, "late", "next", "handoff"); err != nil {
					t.Fatal(err)
				}
			}
			e.drainOrphanedQueue(session, e.sessions, key, a, "")
			released := func() bool {
				e.topicMu.Lock()
				defer e.topicMu.Unlock()
				return g.running[key] == nil
			}
			if tc == "rotation_failure" {
				tfWait(t, func() bool { op, _ := e.sessions.Rotation("late"); return op.Status == "FAILED" && !session.Busy() })
				tfWait(t, released)
			}
			if session.Busy() || !released() {
				t.Fatal("topic slot retained after releasing primary")
			}
		})
	}
}

type qxAcceptGate struct {
	*tqPlatform
	entered, release chan struct{}
}

func (p *qxAcceptGate) ReconstructReplyCtx(key string) (any, error) {
	close(p.entered)
	<-p.release
	return p.tqPlatform.ReconstructReplyCtx(key)
}

// Pause after LookupActive but before accept reserves its snapshot. The
// lifecycle command can start or finish without any sleeps or test-only hook.
func TestQueueExecutorAcceptLifecycle(t *testing.T) {
	for _, tc := range []string{"new", "switching", "stop"} {
		t.Run(tc, func(t *testing.T) {
			const key = "test:chat:commander"
			p := &qxAcceptGate{&tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}}, make(chan struct{}), make(chan struct{})}
			a := &tfAgent{started: make(chan tfStart, 2)}
			e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
			e.dataDir = t.TempDir()
			if tc != "stop" {
				defer e.Stop()
			}
			old := e.sessions.GetOrCreateActive(key)
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
			result := make(chan int, 1)
			go func() {
				_, code, _ := x.accept(queueTurnRequest{ItemID: "race", Project: "test", SessionKey: key, Prompt: "PATROL", NewSession: true})
				result <- code
			}()
			select {
			case <-p.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("accept not reached")
			}
			want := http.StatusConflict
			switch tc {
			case "new":
				e.cmdNew(p, &Message{SessionKey: key, Platform: "test", ReplyCtx: tfContext{"chat", "", "root"}}, nil)
				if e.sessions.LookupActive(key) == old {
					t.Fatal("/new did not switch")
				}
			case "switching":
				defer e.beginRotationLifecycle(key)()
			case "stop":
				if err := e.Stop(); err != nil {
					t.Fatal(err)
				}
				want = http.StatusServiceUnavailable
			}
			close(p.release)
			select {
			case code := <-result:
				if code != want {
					e.cancel()
					qxWaitReported(t, x)
					t.Fatalf("stale reservation accepted: got HTTP %d, want %d", code, want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("accept deadlock")
			}
			if old.Busy() || len(e.interactiveStates) != 0 || len(x.items) != 0 || len(a.started) != 0 {
				t.Fatal("rejected accept leaked a reservation")
			}
		})
	}
}

// A live primary may already have an idle callback in flight when the
// patrol takes the reservation. Simulate both the old and a re-armed token.
func TestQueueExecutorNewSessionDrainsTimersIdleRace(t *testing.T) {
	for _, withTimer := range []bool{true, false} {
		name := "empty"
		if withTimer {
			name = "timer"
		}
		t.Run(name, func(t *testing.T) {
			const key = "test:chat:commander"
			e, p, a := qxEnv(t)
			e.SetAgentSessionIdleTimeout(time.Hour)
			tfSend(e, p.tfPlatform, "", "MAIN")
			main := tfNext(t, a, "MAIN")
			main.s.finish("READY")
			qxIdle(t, e, key)
			e.interactiveMu.Lock()
			state := e.interactiveStates[key]
			e.interactiveMu.Unlock()
			token := func() uint64 { state.mu.Lock(); defer state.mu.Unlock(); return state.agentSessionIdleToken }
			old := token()
			if old == 0 {
				t.Fatal("missing idle callback")
			}
			x, side, _, _ := qxPatrol(t, e, a, key)
			e.cleanupInteractiveStateForIdleToken(key, state, old, time.Hour)
			e.scheduleAgentSessionIdleClose(key, state)
			if next := token(); next != 0 {
				e.cleanupInteractiveStateForIdleToken(key, state, next, time.Hour)
			}
			if !main.s.Alive() {
				t.Fatal("idle callback closed reserved primary")
			}
			if withTimer {
				qxFireTimer(t, e, key)
			}
			side.s.finish("DONE")
			if withTimer {
				start := tfNext(t, a, "FIRST")
				if start.s != main.s {
					t.Fatal("primary changed during idle callback")
				}
				start.s.finish("DELIVERED")
			}
			qxWaitReported(t, x)
			qxIdle(t, e, key)
			if token() == 0 || token() == old {
				t.Fatal("idle close was not re-armed")
			}
			e.cleanupInteractiveStateForIdleToken(key, state, token(), time.Hour)
			if main.s.Alive() {
				t.Fatal("idle callback blocked after patrol")
			}
		})
	}
}

func TestDrainOrphanedQueueLateTimer(t *testing.T) {
	for _, kind := range []string{"full", "dead", "stopped", "shutdown"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			state := &interactiveState{platform: p}
			want := "is busy"
			switch kind {
			case "full":
				e.maxQueuedMessages = 0
				state.placeholder = true
				want = "queue refused the prompt"
			case "dead":
				state.agentSession = &tfSession{closed: true}
			case "stopped":
				state.stopped = true
			case "shutdown":
				e.cancel()
				state = nil
			}
			if state != nil {
				e.interactiveStates[qxRoute] = state
			}
			err := e.queueScheduledForBusySession(p, &Message{SessionKey: qxRoute, Content: "REJECT"}, active, e.sessions, qxRoute, a, "")
			if err == nil || !strings.Contains(err.Error(), want) || active.Busy() || len(a.started) != 0 || qxPrimary(e) != state {
				t.Fatalf("refused prompt retried or accepted: %v", err)
			}
			if state != nil && len(state.pendingMessages) > 0 {
				t.Fatal("refused prompt queued")
			}
		})
	}
	const key = "test:chat:commander"
	e, p, a := qxEnv(t)
	session := e.sessions.GetOrCreateActive(key)
	if !session.TryLock() {
		t.Fatal("primary busy")
	}
	e.ensureInteractiveStateForQueueing(key, p, nil)
	// The timer saw busy, but the empty drain won interactiveMu before
	// the append. The retry must not turn a rejected/full queue into success.
	if session.TryLock() {
		t.Fatal("missing reservation")
	}
	e.drainOrphanedQueue(session, e.sessions, key, a, "")
	done := make(chan error, 1)
	go func() {
		done <- e.queueScheduledForBusySession(p, &Message{SessionKey: key, Platform: "test", UserID: "timer", Content: "LATE"}, session, e.sessions, key, a, "")
	}()
	select {
	case err := <-done:
		t.Fatalf("timer lost after release: %v", err)
	case start := <-a.started:
		if !strings.Contains(start.prompt, "LATE") {
			t.Fatal(start.prompt)
		}
		start.s.finish("ACK")
	case <-time.After(3 * time.Second):
		t.Fatal("late timer blocked")
	}
	if err := <-done; err != nil || session.Busy() || len(a.started) > 0 {
		t.Fatalf("late timer did not finish once: %v", err)
	}
}

// Inspect accept's postcondition immediately, without waiting for PATROL.
// Mute and reply tracking belong to the side turn only.
func TestQueueExecutorAcceptColdReservation(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	active := e.sessions.GetOrCreateActive(key)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
	req := queueTurnRequest{ItemID: "q_cold", Project: "test", SessionKey: key, Prompt: "PATROL", NewSession: true, Mute: true}
	if _, code, err := x.accept(req); err != nil || code != http.StatusAccepted {
		t.Fatalf("accept: HTTP %d, %v", code, err)
	}
	e.interactiveMu.Lock()
	primary := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if primary == nil || !active.Busy() {
		t.Fatal("accept returned without reserving the primary queue")
	}
	primary.mu.Lock()
	ok := primary.placeholder && primary.agentSession == nil && primary.platform == p && primary.replyCtx == (tfContext{"chat", "", "root"})
	primary.mu.Unlock()
	if !ok {
		t.Fatal("missing primary placeholder or muted reply target")
	}
	qxFireTimer(t, e, key)
	side := tfNext(t, a, "PATROL")
	side.s.finish("MUTED")
	first := tfNext(t, a, "FIRST")
	first.s.finish("VISIBLE")
	qxWaitReported(t, x)
	qxIdle(t, e, key)
	if side.s == first.s || tfSaw(p.tfPlatform, "MUTED") || !tfSaw(p.tfPlatform, "VISIBLE") || len(a.started) != 0 {
		t.Fatalf("primary and patrol isolation failed: %q", p.getSent())
	}
}

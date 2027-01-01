package core

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// qminMain primes the primary session with one completed turn so later timers
// can queue against a live interactiveState.
func qminMain(t *testing.T, e *Engine, p *tqPlatform, a *tfAgent, key string) (*Session, tfStart) {
	t.Helper()
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN",
		UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	main := tfNext(t, a, "MAIN")
	main.s.finish("MAIN-DONE")
	qxIdle(t, e, key)
	active := e.sessions.LookupActive(key)
	if active == nil {
		t.Fatal("no active session")
	}
	return active, main
}

func qminExecutor(t *testing.T, e *Engine) (*queueExecutor, chan queueTurnReport) {
	t.Helper()
	finished := make(chan queueTurnReport, 1)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(),
		func(_ context.Context, _, event string, report queueTurnReport) error {
			if event == "finished" {
				finished <- report
			}
			return nil
		})
	x.halt = func(string) (bool, error) { return false, nil }
	return x, finished
}

func qminEntry(t *testing.T, x *queueExecutor, itemID string) *queueExecution {
	t.Helper()
	x.mu.Lock()
	defer x.mu.Unlock()
	entry := x.items[itemID]
	if entry == nil {
		t.Fatalf("no queue entry for %s", itemID)
	}
	return entry
}

func qminWaitRunDone(t *testing.T, entry *queueExecution) {
	t.Helper()
	select {
	case <-entry.runDone:
	case <-time.After(4 * time.Second):
		t.Fatal("side turn did not exit")
	}
}

func qminFinished(t *testing.T, ch <-chan queueTurnReport) queueTurnReport {
	t.Helper()
	select {
	case report := <-ch:
		return report
	case <-time.After(4 * time.Second):
		t.Fatal("no finished report")
		return queueTurnReport{}
	}
}

// A new_per_run queue turn reserves the primary session but runs on a side
// session. A timer queued on the primary session while the side turn runs must
// be drained as soon as the side turn exits, with no extra message.
// Negative control: pass the side key to drainOrphanedQueue instead of the
// primary key and the timer never starts.
func TestQueueMinNewSessionDrainsTimer(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	active, main := qminMain(t, e, p, a, key)
	if active == nil {
		t.Fatal("missing primary session")
	}
	x, finished := qminExecutor(t, e)
	req := queueTurnRequest{ItemID: "q_min_drain", Attempt: "a1", Project: "test",
		SessionKey: key, Prompt: "PATROL", NewSession: true}
	if _, code, err := x.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept side turn = HTTP %d %v", code, err)
	}
	side := tfNext(t, a, "PATROL")
	if side.s == main.s {
		t.Fatal("new_per_run turn did not use a side session")
	}

	if err := e.ExecuteTimerJob(&TimerJob{ID: "t_min", SessionKey: key, Prompt: "QUEUED-TIMER"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer during side turn = %v, want ErrQueuedForBusySession", err)
	}
	select {
	case got := <-a.started:
		t.Fatalf("timer started before side turn exited: %q", got.prompt)
	default:
	}

	side.s.finish("PATROL-DONE")
	timer := tfNext(t, a, "QUEUED-TIMER")
	if timer.s != main.s {
		t.Fatal("queued timer did not resume the primary agent session")
	}
	report := qminFinished(t, finished)
	if report.Status != queueReportDone || !strings.Contains(report.Tail, "PATROL-DONE") {
		t.Fatalf("side report = %+v", report)
	}
	timer.s.finish("TIMER-DONE")
	tfWait(t, func() bool { return tfSaw(p.tfPlatform, "TIMER-DONE") })
	qxIdle(t, e, key)
	select {
	case got := <-a.started:
		t.Fatalf("duplicate start: %q", got.prompt)
	default:
	}
}

// qminAgent wraps tfAgent so a test can pause (or probe) the side turn at the
// exact moment cleanupInteractiveState closes the side agent session, right
// before the primary-session lock is handed to drainOrphanedQueue.
type qminAgent struct {
	*tfAgent
	hookMu  sync.Mutex
	onClose func(*tfSession)
}

func (a *qminAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	as, err := a.tfAgent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &qminGatedSession{tfSession: as.(*tfSession), agent: a}, nil
}

func (a *qminAgent) setOnClose(fn func(*tfSession)) {
	a.hookMu.Lock()
	a.onClose = fn
	a.hookMu.Unlock()
}

type qminGatedSession struct {
	*tfSession
	agent *qminAgent
}

func (s *qminGatedSession) Close() error {
	s.agent.hookMu.Lock()
	fn := s.agent.onClose
	s.agent.hookMu.Unlock()
	if fn != nil {
		fn(s.tfSession)
	}
	return s.tfSession.Close()
}

func qminHookedEnv(t *testing.T) (*Engine, *tqPlatform, *qminAgent) {
	t.Helper()
	p := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
	a := &qminAgent{tfAgent: &tfAgent{started: make(chan tfStart, 32)}}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	t.Cleanup(func() { _ = e.Stop() })
	return e, p, a
}

// A new user turn racing against the side-turn handoff must not overtake the
// already-queued timer or run concurrently with it, and the primary lock must
// be handed over with no free window.
// Negative controls: release the primary lock before re-acquiring it for the
// drain and the TryLock probe or the new turn wins the gap; rely on the
// x.items scan instead of the handed-off session lock and the post-report
// accept returns 202 instead of 409.
func TestQueueMinNewSessionNoCutInLine(t *testing.T) {
	e, p, a := qminHookedEnv(t)
	const key = "test:chat:commander"
	active, main := qminMain(t, e, p, a.tfAgent, key)
	x, finished := qminExecutor(t, e)
	gateEntered := make(chan struct{})
	gateRelease := make(chan struct{})
	var gateOnce, releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(gateRelease) }) }
	t.Cleanup(releaseGate)
	a.setOnClose(func(*tfSession) {
		gateOnce.Do(func() {
			close(gateEntered)
			<-gateRelease
		})
	})
	req := queueTurnRequest{ItemID: "q_min_order", Attempt: "a1", Project: "test",
		SessionKey: key, Prompt: "PATROL", NewSession: true}
	if _, code, err := x.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept side turn = HTTP %d %v", code, err)
	}
	entry := qminEntry(t, x, req.ItemID)
	side := tfNext(t, a.tfAgent, "PATROL")
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t_first", SessionKey: key, Prompt: "QUEUED-TIMER"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer during side turn = %v, want ErrQueuedForBusySession", err)
	}
	side.s.finish("PATROL-DONE")
	select {
	case <-gateEntered:
	case <-time.After(4 * time.Second):
		t.Fatal("side session close never started")
	}

	// Probe the primary lock across the handoff: it is held by the side turn,
	// then by the drain goroutine; it must never be free.
	probeStop := make(chan struct{})
	probeHit := make(chan struct{}, 1)
	var probeWG sync.WaitGroup
	var probeStopOnce sync.Once
	stopProbe := func() { probeStopOnce.Do(func() { close(probeStop); probeWG.Wait() }) }
	t.Cleanup(stopProbe)
	probeWG.Add(1)
	go func() {
		defer probeWG.Done()
		for {
			select {
			case <-probeStop:
				return
			default:
			}
			if active.TryLock() {
				select {
				case probeHit <- struct{}{}:
				default:
				}
				active.Unlock()
				return
			}
			runtime.Gosched()
		}
	}()

	userDone := make(chan struct{})
	go func() {
		e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "NEW-TURN", Content: "NEW-TURN",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
		close(userDone)
	}()
	// Hold the primary session's own mutex while the side turn exits: a
	// handoff that unlocks the primary session blocks here and never closes
	// runDone, while a direct ownership transfer closes runDone promptly and
	// leaves the drain goroutine owning the lock.
	var unlockActiveOnce sync.Once
	unlockActive := func() { unlockActiveOnce.Do(active.mu.Unlock) }
	active.mu.Lock()
	t.Cleanup(unlockActive)
	releaseGate()
	select {
	case <-entry.runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("side turn exit blocked: primary lock was released instead of handed off")
	}
	unlockActive()

	timer := tfNext(t, a.tfAgent, "QUEUED-TIMER")
	stopProbe()
	select {
	case <-probeHit:
		t.Fatal("primary session lock was free during the handoff window")
	default:
	}
	if timer.s != main.s {
		t.Fatal("queued timer did not stay on the primary agent session")
	}
	select {
	case <-userDone:
	case <-time.After(4 * time.Second):
		t.Fatal("concurrent user message blocked")
	}

	report := qminFinished(t, finished)
	if report.Status != queueReportDone {
		t.Fatalf("side report = %+v", report)
	}
	// The entry is gone once reportTurn returns; a second accept must still be
	// refused by the handed-off primary session lock while the timer runs.
	tfWait(t, func() bool {
		x.mu.Lock()
		defer x.mu.Unlock()
		return x.items["q_min_order"] == nil
	})
	if _, code, _ := x.accept(queueTurnRequest{ItemID: "q_min_second", Attempt: "a2", Project: "test",
		SessionKey: key, Prompt: "SECOND"}); code != http.StatusConflict {
		t.Fatalf("accept during handed-off timer = HTTP %d, want 409", code)
	}

	timer.s.finish("TIMER-DONE")
	next := tfNext(t, a.tfAgent, "NEW-TURN")
	if next.s != timer.s {
		t.Fatal("queued user turn started a second agent session")
	}
	next.s.finish("NEW-TURN-DONE")
	tfWait(t, func() bool { return tfSaw(p.tfPlatform, "NEW-TURN-DONE") })
	qxIdle(t, e, key)
	select {
	case got := <-a.started:
		t.Fatalf("concurrent double run: %q", got.prompt)
	default:
	}
}

// Stopping the side turn must close runDone and send the finished receipt
// promptly even while the handed-off primary timer is still running.
func TestQueueMinNewSessionStop(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	_, main := qminMain(t, e, p, a, key)
	x, finished := qminExecutor(t, e)
	req := queueTurnRequest{ItemID: "q_min_stop", Attempt: "a_stop", Project: "test",
		SessionKey: key, Prompt: "PATROL", NewSession: true}
	start, code, err := x.accept(req)
	if code != http.StatusAccepted || err != nil {
		t.Fatalf("accept side turn = HTTP %d %v", code, err)
	}
	_ = tfNext(t, a, "PATROL")
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t_stop", SessionKey: key, Prompt: "SLOW-TIMER"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer during side turn = %v, want ErrQueuedForBusySession", err)
	}
	rows := x.applySessions("test", nil)
	if len(rows) != 1 || rows[0].TurnID != start.TurnID || rows[0].LastEventAt == nil {
		t.Fatalf("side turn snapshot = %+v", rows)
	}
	stop := queueStopRequest{ItemID: req.ItemID, Attempt: req.Attempt, TurnID: start.TurnID, LastEventAt: *rows[0].LastEventAt}
	if code, err := x.stop(t.Context(), stop); code != http.StatusAccepted || err != nil {
		t.Fatalf("stop = HTTP %d %v", code, err)
	}
	timer := tfNext(t, a, "SLOW-TIMER")
	if timer.s != main.s {
		t.Fatal("stopped side turn did not hand off to the primary timer")
	}
	report := qminFinished(t, finished)
	if report.Status != queueReportFailed {
		t.Fatalf("stopped side report = %+v, want failed", report)
	}
	timer.s.finish("SLOW-TIMER-DONE")
	tfWait(t, func() bool { return tfSaw(p.tfPlatform, "SLOW-TIMER-DONE") })
	qxIdle(t, e, key)
}

// A canceled engine must release the primary lock without starting any drain.
func TestQueueMinNewSessionEngineShutdown(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	active, _ := qminMain(t, e, p, a, key)
	x, finished := qminExecutor(t, e)
	req := queueTurnRequest{ItemID: "q_min_ctx", Attempt: "a_ctx", Project: "test",
		SessionKey: key, Prompt: "PATROL", NewSession: true}
	if _, code, err := x.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept side turn = HTTP %d %v", code, err)
	}
	entry := qminEntry(t, x, req.ItemID)
	side := tfNext(t, a, "PATROL")
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t_ctx", SessionKey: key, Prompt: "ORPHAN-TIMER"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer during side turn = %v, want ErrQueuedForBusySession", err)
	}
	e.cancel()
	side.s.finish("PATROL-DONE")
	qminWaitRunDone(t, entry)
	_ = qminFinished(t, finished)
	if !active.TryLock() {
		t.Fatal("primary session lock not released after engine shutdown")
	}
	active.Unlock()
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		t.Fatal("primary interactive state missing")
	}
	state.mu.Lock()
	queued := len(state.pendingMessages)
	state.mu.Unlock()
	if queued != 1 {
		t.Fatalf("queued timer count = %d, want 1 untouched", queued)
	}
	select {
	case got := <-a.started:
		t.Fatalf("timer drained despite canceled engine: %q", got.prompt)
	default:
	}
}

// If the primary route switched to a new session while the side turn ran, the
// side exit must only unlock the old session and leave the new session's queue
// and lock alone.
func TestQueueMinNewSessionRouteSwitch(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	active, _ := qminMain(t, e, p, a, key)
	x, finished := qminExecutor(t, e)
	req := queueTurnRequest{ItemID: "q_min_switch", Attempt: "a_switch", Project: "test",
		SessionKey: key, Prompt: "PATROL", NewSession: true}
	if _, code, err := x.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept side turn = HTTP %d %v", code, err)
	}
	entry := qminEntry(t, x, req.ItemID)
	side := tfNext(t, a, "PATROL")

	// Use the real /new lifecycle. Changing only the mapping leaves the live
	// primary backend attached to the busy owner and triggers errPushConflict.
	e.cmdNew(p, &Message{Platform: "test", SessionKey: key, UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}}, []string{"switched"})
	switched := e.sessions.LookupActive(key)
	if !active.Busy() {
		t.Fatal("switch released the side turn's primary reservation")
	}
	if switched == nil || switched.GetName() != "switched" || switched == active {
		t.Fatal("active session did not switch")
	}
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "B-FIRST", Content: "B-FIRST",
		UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	first := tfNext(t, a, "B-FIRST")
	if first.s == side.s {
		t.Fatal("new active session reused the side agent session")
	}
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "B-SECOND", Content: "B-SECOND",
		UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})

	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		t.Fatal("new active interactive state missing")
	}
	state.mu.Lock()
	logical := state.logicalSessionID
	queued := len(state.pendingMessages)
	state.mu.Unlock()
	if logical != switched.ID || queued != 1 {
		t.Fatalf("new session state = logical %q queued %d, want %q and 1", logical, queued, switched.ID)
	}

	side.s.finish("PATROL-DONE")
	qminWaitRunDone(t, entry)
	_ = qminFinished(t, finished)
	if active.Busy() {
		t.Fatal("old active session remained locked after side exit")
	}
	if !switched.Busy() {
		t.Fatal("side exit released the new active session lock")
	}
	state.mu.Lock()
	queued = len(state.pendingMessages)
	state.mu.Unlock()
	if queued != 1 {
		t.Fatalf("side exit changed new session queue: %d", queued)
	}
	select {
	case got := <-a.started:
		t.Fatalf("side exit consumed new session message: %q", got.prompt)
	default:
	}

	first.s.finish("B-FIRST-DONE")
	second := tfNext(t, a, "B-SECOND")
	if second.s != first.s {
		t.Fatal("new session queued turn changed backend")
	}
	second.s.finish("B-SECOND-DONE")
	tfWait(t, func() bool { return tfSaw(p.tfPlatform, "B-SECOND-DONE") })
	qxIdle(t, e, key)
}

// drainOrphanedQueue must refuse drains for a session that is no longer the
// active route, and for a state owned by a different logical session, while
// still releasing the passed session lock.
func TestQueueMinDrainWrongSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		// activeCaller makes the caller the active session so the drain gets
		// past the route fence and reaches the logicalSessionID fence.
		activeCaller bool
	}{
		{"side_caller", false},
		{"active_caller_stale_state", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			owner := e.sessions.NewSession(key, "owner")
			var caller *Session
			if tc.activeCaller {
				caller = e.sessions.NewSession(key, "caller")
			} else {
				caller = e.sessions.NewSideSession(key, "caller")
			}
			if e.sessions.LookupActive(key) != map[bool]*Session{true: caller, false: owner}[tc.activeCaller] {
				t.Fatal("unexpected active session setup")
			}
			if !caller.TryLock() {
				t.Fatal("caller lock failed")
			}
			backend := &tfSession{id: "owner-backend", events: make(chan Event, 4), a: a}
			state := &interactiveState{
				logicalSessionID: owner.ID,
				agentSession:     backend,
				platform:         p,
				replyCtx:         tfContext{"chat", "", "root"},
				pendingMessages: []queuedMessage{{
					content: "OTHER-QUEUED", platform: p, replyCtx: tfContext{"chat", "", "root"},
				}},
			}
			e.interactiveMu.Lock()
			e.interactiveStates[key] = state
			e.interactiveMu.Unlock()

			drained := make(chan struct{})
			go func() {
				e.drainOrphanedQueue(caller, e.sessions, key, a, "")
				close(drained)
			}()
			select {
			case <-drained:
			case <-time.After(4 * time.Second):
				t.Fatal("wrong-session drain did not return promptly")
			}
			if caller.Busy() {
				t.Fatal("wrong-session drain did not release the caller lock")
			}
			state.mu.Lock()
			queued, stopped := len(state.pendingMessages), state.stopped
			state.mu.Unlock()
			if queued != 1 || stopped {
				t.Fatalf("other session state changed: queued=%d stopped=%v", queued, stopped)
			}
			if !backend.Alive() {
				t.Fatal("other session backend was closed")
			}
			select {
			case got := <-a.started:
				t.Fatalf("wrong-session drain sent %q", got.prompt)
			default:
			}
			if tfSaw(p.tfPlatform, "agent session ended") {
				t.Fatalf("wrong-session drain dropped the queue: %q", p.getSent())
			}
		})
	}
}

// The entry ctx guard must stop a drain once the engine is shutting down,
// leaving the queued message untouched and releasing the session lock.
// Negative control: remove the ctx guard and the drain drops the queue.
func TestQueueMinDrainEngineShutdown(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	active := e.sessions.NewSession(key, "active")
	if !active.TryLock() {
		t.Fatal("active lock failed")
	}
	backend := &tfSession{id: "active-backend", events: make(chan Event, 4), a: a}
	state := &interactiveState{
		logicalSessionID: active.ID,
		agentSession:     backend,
		platform:         p,
		replyCtx:         tfContext{"chat", "", "root"},
		pendingMessages: []queuedMessage{{
			content: "SHUTDOWN-QUEUED", platform: p, replyCtx: tfContext{"chat", "", "root"},
		}},
	}
	e.interactiveMu.Lock()
	e.interactiveStates[key] = state
	e.interactiveMu.Unlock()
	e.cancel()

	done := make(chan struct{})
	go func() {
		e.drainOrphanedQueue(active, e.sessions, key, a, "")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("shutdown drain did not return promptly")
	}
	if active.Busy() {
		t.Fatal("shutdown drain did not release the session lock")
	}
	state.mu.Lock()
	queued, stopped := len(state.pendingMessages), state.stopped
	state.mu.Unlock()
	if queued != 1 || stopped {
		t.Fatalf("shutdown drain changed state: queued=%d stopped=%v", queued, stopped)
	}
	if tfSaw(p.tfPlatform, "agent session ended") {
		t.Fatalf("shutdown drain dropped the queue: %q", p.getSent())
	}
	select {
	case got := <-a.started:
		t.Fatalf("shutdown drain sent %q", got.prompt)
	default:
	}
}

type qminSlowAliveSession struct {
	stubAgentSession
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *qminSlowAliveSession) Alive() bool {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return true
}

// cleanupInteractiveState may race with drainOrphanedQueue on the same key;
// under -race the locked backend snapshot must stay race-free and the session
// lock must be released exactly once.
func TestQueueMinCleanupRace(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	session := e.sessions.NewSession(key, "active")
	if !session.TryLock() {
		t.Fatal("active lock failed")
	}
	backend := &qminSlowAliveSession{entered: make(chan struct{}), release: make(chan struct{})}
	state := &interactiveState{
		logicalSessionID: session.ID,
		agentSession:     backend,
		platform:         p,
		replyCtx:         tfContext{"chat", "", "root"},
		pendingMessages: []queuedMessage{{
			content: "RACE-QUEUED", platform: p, replyCtx: tfContext{"chat", "", "root"},
		}},
	}
	e.interactiveMu.Lock()
	e.interactiveStates[key] = state
	e.interactiveMu.Unlock()

	drained := make(chan struct{})
	go func() {
		e.drainOrphanedQueue(session, e.sessions, key, a, "")
		close(drained)
	}()
	select {
	case <-backend.entered:
	case <-time.After(4 * time.Second):
		close(backend.release)
		t.Fatal("drain never reached the backend liveness check")
	}
	cleaned := make(chan struct{})
	go func() {
		e.cleanupInteractiveState(key)
		close(cleaned)
	}()
	select {
	case <-cleaned:
	case <-time.After(4 * time.Second):
		close(backend.release)
		t.Fatal("cleanup blocked behind drain")
	}
	close(backend.release)
	select {
	case <-drained:
	case <-time.After(4 * time.Second):
		t.Fatal("drain did not finish after cleanup released the backend")
	}
	if session.Busy() {
		t.Fatal("session lock was not released after concurrent cleanup")
	}
}

// Muting the side turn only wraps its local platform; a timer queued on the
// primary session still drains through the original non-muted platform.
func TestQueueMinMuteIsolation(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	_, main := qminMain(t, e, p, a, key)
	p.clearSent()
	x, finished := qminExecutor(t, e)
	req := queueTurnRequest{ItemID: "q_min_mute", Attempt: "a_mute", Project: "test",
		SessionKey: key, Prompt: "MUTED-SIDE", Mute: true, Visible: true, NewSession: true}
	if _, code, err := x.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept muted side turn = HTTP %d %v", code, err)
	}
	side := tfNext(t, a, "MUTED-SIDE")
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t_mute", SessionKey: key, Prompt: "MAIN-TIMER"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer during muted side turn = %v, want ErrQueuedForBusySession", err)
	}
	side.s.finish("MUTED-SIDE-REPLY")
	timer := tfNext(t, a, "MAIN-TIMER")
	if timer.s != main.s {
		t.Fatal("muted side exit did not resume the primary agent session")
	}
	report := qminFinished(t, finished)
	if report.Status != queueReportDone || !strings.Contains(report.Tail, "MUTED-SIDE-REPLY") {
		t.Fatalf("muted side report = %+v", report)
	}
	timer.s.finish("MAIN-TIMER-DONE")
	tfWait(t, func() bool { return tfSaw(p.tfPlatform, "MAIN-TIMER-DONE") })
	if tfSaw(p.tfPlatform, "MUTED-SIDE") {
		t.Fatalf("muted side output leaked to primary platform: %q", p.getSent())
	}
	qxIdle(t, e, key)
}

// A late drain for a non-active session must not touch the new active
// session's unbound placeholder state (created by /new or a cold start) or
// drop its queued messages.
func TestQueueMinDrainPlaceholderOtherSession(t *testing.T) {
	e, p, _ := qxEnv(t)
	const key = "test:chat:commander"
	old := e.sessions.NewSession(key, "old")
	fresh := e.sessions.NewSession(key, "fresh")
	if e.sessions.LookupActive(key) != fresh || fresh == old {
		t.Fatal("active session did not switch")
	}
	if !old.TryLock() {
		t.Fatal("old session lock failed")
	}
	placeholder := &interactiveState{
		platform: p,
		replyCtx: tfContext{"chat", "", "root"},
		pendingMessages: []queuedMessage{{
			content: "M2", platform: p, replyCtx: tfContext{"chat", "", "root"},
		}},
	}
	e.interactiveMu.Lock()
	e.interactiveStates[key] = placeholder
	e.interactiveMu.Unlock()

	done := make(chan struct{})
	go func() {
		e.drainOrphanedQueue(old, e.sessions, key, e.agent, "")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("late drain for old session did not return promptly")
	}
	if old.Busy() {
		t.Fatal("old session lock not released")
	}
	placeholder.mu.Lock()
	queued, stopped := len(placeholder.pendingMessages), placeholder.stopped
	placeholder.mu.Unlock()
	if queued != 1 || stopped {
		t.Fatalf("new session placeholder changed: queued=%d stopped=%v", queued, stopped)
	}
	if tfSaw(p.tfPlatform, "agent session ended") {
		t.Fatalf("late drain dropped the new session queue: %q", p.getSent())
	}
}

// The same fence applies to a cold, still-unbound placeholder on the active
// session: the drain must leave the queue for the normal start path to adopt.
func TestQueueMinDrainPlaceholderSameSession(t *testing.T) {
	e, p, _ := qxEnv(t)
	const key = "test:chat:commander"
	active := e.sessions.NewSession(key, "active")
	if !active.TryLock() {
		t.Fatal("active session lock failed")
	}
	placeholder := &interactiveState{
		platform: p,
		replyCtx: tfContext{"chat", "", "root"},
		pendingMessages: []queuedMessage{{
			content: "M1", platform: p, replyCtx: tfContext{"chat", "", "root"},
		}},
	}
	e.interactiveMu.Lock()
	e.interactiveStates[key] = placeholder
	e.interactiveMu.Unlock()

	done := make(chan struct{})
	go func() {
		e.drainOrphanedQueue(active, e.sessions, key, e.agent, "")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal("drain for cold placeholder did not return promptly")
	}
	if active.Busy() {
		t.Fatal("active session lock not released")
	}
	placeholder.mu.Lock()
	queued, stopped := len(placeholder.pendingMessages), placeholder.stopped
	placeholder.mu.Unlock()
	if queued != 1 || stopped {
		t.Fatalf("cold placeholder changed: queued=%d stopped=%v", queued, stopped)
	}
	if tfSaw(p.tfPlatform, "agent session ended") {
		t.Fatalf("drain dropped the cold placeholder queue: %q", p.getSent())
	}
}

// Canceling only the executor context (engine still alive) must also release
// the primary lock without starting a drain.
func TestQueueMinNewSessionExecutorShutdown(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	active, _ := qminMain(t, e, p, a, key)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan queueTurnReport, 1)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx,
		func(_ context.Context, _, event string, report queueTurnReport) error {
			if event == "finished" {
				finished <- report
			}
			return nil
		})
	x.halt = func(string) (bool, error) { return false, nil }
	req := queueTurnRequest{ItemID: "q_min_xctx", Attempt: "a_xctx", Project: "test",
		SessionKey: key, Prompt: "PATROL", NewSession: true}
	if _, code, err := x.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept side turn = HTTP %d %v", code, err)
	}
	entry := qminEntry(t, x, req.ItemID)
	side := tfNext(t, a, "PATROL")
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t_xctx", SessionKey: key, Prompt: "ORPHAN-TIMER"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer during side turn = %v, want ErrQueuedForBusySession", err)
	}
	cancel()
	side.s.finish("PATROL-DONE")
	qminWaitRunDone(t, entry)
	if !active.TryLock() {
		t.Fatal("primary session lock not released after executor shutdown")
	}
	active.Unlock()
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		t.Fatal("primary interactive state missing")
	}
	state.mu.Lock()
	queued := len(state.pendingMessages)
	state.mu.Unlock()
	if queued != 1 {
		t.Fatalf("queued timer count = %d, want 1 untouched", queued)
	}
	select {
	case got := <-a.started:
		t.Fatalf("timer drained despite canceled executor: %q", got.prompt)
	default:
	}
}

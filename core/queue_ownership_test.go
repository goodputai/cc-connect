package core

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Hold cleanup at each blocking operation after it detaches the old backend.
type qxClosingBackend struct {
	*tfSession
	entered, release chan struct{}
}

func (s *qxClosingBackend) Close() error {
	close(s.entered)
	<-s.release
	return s.tfSession.Close()
}

func TestCleanupCAS_ReservationDuringClose(t *testing.T) {
	e, p, _ := qxEnv(t)
	active := e.sessions.GetOrCreateActive(qxRoute)
	reader, stop := context.WithCancel(t.Context())
	readerDone := make(chan struct{})
	backend := &qxClosingBackend{&tfSession{events: make(chan Event)}, make(chan struct{}), make(chan struct{})}
	old := &interactiveState{agentSession: backend, logicalSessionID: active.ID, unsolicitedCancel: stop, unsolicitedDone: readerDone}
	e.interactiveStates[qxRoute] = old
	done := make(chan struct{})
	go func() { defer close(done); e.cleanupInteractiveState(qxRoute) }()
	check := func(stage string) {
		req := queueTurnRequest{SessionKey: qxRoute, NewSession: true}
		_, code, _ := e.reserveQueueSession(req, e.sessions, active, p, nil, qxRoute, "", queueBindingSnapshot{})
		if code == http.StatusAccepted {
			active.UnlockWithoutUpdate()
		}
		if code != http.StatusConflict || active.Busy() || qxPrimary(e) != old || !old.isStopped() {
			t.Errorf("%s: closing primary replaced or reserved, HTTP %d", stage, code)
		}
	}
	select {
	case <-reader.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("reader not cancelled")
	}
	check("reader")
	close(readerDone)
	select {
	case <-backend.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("close not reached")
	}
	check("close")
	// Simulate a concurrent publisher during Close without an expected pointer.
	next := &interactiveState{placeholder: true, platform: p}
	e.interactiveMu.Lock()
	e.interactiveStates[qxRoute] = next
	e.interactiveMu.Unlock()
	close(backend.release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("cleanup blocked")
	}
	if qxPrimary(e) != next || next.isStopped() {
		t.Fatal("old cleanup deleted replacement during Close")
	}
}

func TestCleanupCAS_MissingState(t *testing.T) {
	for _, kind := range []string{"absent", "nil"} {
		t.Run(kind, func(t *testing.T) {
			e, p, _ := qxEnv(t)
			if kind == "nil" {
				e.interactiveStates[qxRoute] = nil
				e.cleanupInteractiveState(qxRoute)
				if _, ok := e.interactiveStates[qxRoute]; !ok {
					t.Fatal("cleanup deleted a nil entry instead of returning immediately")
				}
			}
			// A publisher that wins the first lookup may legitimately be
			// stopped. If cleanup saw an empty map, it must never erase a later
			// publication without stopping it. Exercise both contenders together.
			for range 32 {
				e.interactiveMu.Lock()
				if kind == "nil" {
					e.interactiveStates[qxRoute] = nil
				} else {
					delete(e.interactiveStates, qxRoute)
				}
				done := make(chan struct{})
				published := make(chan *interactiveState, 1)
				go func() { defer close(done); e.cleanupInteractiveState(qxRoute) }()
				go func() {
					e.interactiveMu.Lock()
					defer e.interactiveMu.Unlock()
					e.ensureInteractiveStateForQueueingLocked(qxRoute, p, nil, nil)
					published <- e.interactiveStates[qxRoute]
				}()
				e.interactiveMu.Unlock()
				state := <-published
				<-done
				if state == nil || !state.placeholder || (qxPrimary(e) != state && !state.isStopped()) {
					t.Fatal("missing-state cleanup deleted a later publication")
				}
			}
		})
	}
}

// Pause a platform message after it has captured S1. /new and the complete
// first foreground turn of S2 happen before the old caller resumes.
func TestDrainOrphanedQueueFirstHopAfterNew(t *testing.T) {
	e, p, a := qxEnv(t)
	s1 := e.sessions.GetOrCreateActive(qxRoute)
	if !s1.TryLock() {
		t.Fatal("S1 busy")
	}
	defer s1.UnlockWithoutUpdate()
	gate := &qxRecallGate{p, make(chan struct{}), make(chan struct{})}
	e.interactiveStates[qxRoute] = &interactiveState{placeholder: true, platform: gate, currentMessageID: "s1", replyCtx: "root"}
	accepted := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.ReceiveMessage(p, &Message{SessionKey: qxRoute, Platform: "test", Content: "OLD-HUMAN", MessageID: "late", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { accepted++ }})
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("S1 did not reach recall")
	}
	e.cmdNew(p, &Message{SessionKey: qxRoute, Platform: "test", ReplyCtx: tfContext{"chat", "", "root"}}, nil)
	s2 := e.sessions.LookupActive(qxRoute)
	if s2 == s1 || !s1.Busy() {
		t.Fatal("old reservation missing")
	}
	tfSend(e, p.tfPlatform, "", "S2-WARM")
	tfNext(t, a, "S2-WARM").s.finish("READY")
	qxUntil(t, func() bool { return !s2.Busy() })
	hot := qxPrimary(e)
	hot.mu.Lock()
	ready := hot.logicalSessionID == s2.ID && hot.agentSession != nil && hot.agentSession.Alive()
	hot.mu.Unlock()
	if !ready {
		t.Fatal("S2 not warm")
	}
	p.clearSent()
	err := e.queueScheduledForBusySession(p, &Message{SessionKey: qxRoute, Platform: "test", Content: "OLD-TIMER"}, s1, e.sessions, qxRoute, a, "")
	if err == nil || !strings.Contains(err.Error(), "is busy") || errors.Is(err, ErrQueuedForBusySession) {
		t.Errorf("old timer accepted: %v", err)
	}
	close(gate.release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("old input stuck")
	}
	if accepted != 0 || !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
		t.Errorf("old human accepted=%d replies=%q", accepted, p.getSent())
	}
	hot.mu.Lock()
	defer hot.mu.Unlock()
	if len(hot.pendingMessages) != 0 || len(a.started) != 0 || s2.Busy() {
		t.Fatalf("S2 received stale messages: pending=%d", len(hot.pendingMessages))
	}
}

func TestDrainOrphanedQueueMidTurnOwner(t *testing.T) {
	for _, kind := range []string{"replaced", "foreign_id"} {
		t.Run(kind, func(t *testing.T) {
			e, p, _ := qxEnv(t)
			old := e.sessions.GetOrCreateActive(qxRoute)
			if !old.TryLock() {
				t.Fatal("S1 busy")
			}
			defer old.UnlockWithoutUpdate()
			id := "foreign"
			if kind == "replaced" {
				e.cmdNew(p, &Message{SessionKey: qxRoute, Platform: "test", ReplyCtx: tfContext{"chat", "", "root"}}, nil)
				if e.sessions.LookupActive(qxRoute) == old {
					t.Fatal("/new failed")
				}
				// New backend has yet to publish its logical ID.
				id = ""
			}
			live := &userInjectSession{queuingAgentSession: newQueuingSession("s2")}
			state := &interactiveState{platform: p, midTurnReady: true, logicalSessionID: id, agentSession: live}
			e.interactiveStates[qxRoute] = state
			msg := &Message{SessionKey: qxRoute, Platform: "test", MessageID: "old", Content: "STALE"}
			if e.injectUserMessageForBusySession(p, msg, qxRoute, old, e.sessions) || len(live.sendCalls) > 0 || old.HistoryAddedCount() != 0 {
				t.Error("old input injected into replacement")
			}
			err := e.queueScheduledForBusySession(p, msg, old, e.sessions, qxRoute, e.agent, "")
			if err == nil || !strings.Contains(err.Error(), "is busy") || len(state.pendingMessages) != 0 {
				t.Errorf("old input queued: %v", err)
			}
		})
	}
}

func TestProcessRotationFailureQueueGlobalAfterBind(t *testing.T) {
	e, p, global := qxEnv(t)
	e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
	active := e.sessions.GetOrCreateActive(qxRoute)
	if !active.TryLock() {
		t.Fatal("global busy")
	}
	e.ensureInteractiveStateForQueueing(qxRoute, p, nil)
	state := qxPrimary(e)
	if err := e.ExecuteTimerJob(&TimerJob{ID: "late", SessionKey: qxRoute, Prompt: "GLOBAL"}); !errors.Is(err, ErrQueuedForBusySession) {
		t.Fatalf("timer: %v", err)
	}
	dir := t.TempDir()
	a := &tfAgent{started: make(chan tfStart, 4)}
	ws := e.workspacePool.GetOrCreate(dir)
	ws.mu.Lock()
	ws.agent, ws.sessions = a, NewSessionManager(filepath.Join(dir, "sessions.json"))
	ws.mu.Unlock()
	e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", dir)
	if bound, _ := e.sessionContextForKey(qxRoute); bound != a {
		t.Fatal("binding not changed")
	}
	done := make(chan bool, 1)
	go func() { done <- e.processRotationFailureQueue(state, active, e.sessions, qxRoute) }()
	select {
	case start := <-global.started:
		if !strings.Contains(start.prompt, "GLOBAL") {
			t.Error("wrong prompt")
		}
		start.s.finish("OK")
	case start := <-a.started:
		start.s.finish("WRONG")
		t.Error("global timer drifted to newly bound workspace")
	case <-time.After(3 * time.Second):
		t.Fatal("timer not delivered")
	}
	if !<-done || active.Busy() || len(global.started)+len(a.started) != 0 {
		t.Fatal("queue not consumed exactly once")
	}
}

// Both append paths must persist the same refusal across scheduler restarts.
func TestScheduledPromptOwnerChanged(t *testing.T) {
	t.Run("first_append", func(t *testing.T) { testScheduledPromptOwnerChanged(t, false) })
	t.Run("retry_released_queue", func(t *testing.T) { testScheduledPromptOwnerChanged(t, true) })
}

func testScheduledPromptOwnerChanged(t *testing.T, retry bool) {
	t.Helper()
	e, p, a := qxEnv(t)
	old := e.sessions.GetOrCreateActive(qxRoute)
	if !old.TryLock() {
		t.Fatal("old busy")
	}
	if !retry {
		defer old.UnlockWithoutUpdate()
	}
	dir := t.TempDir()
	store, err := NewTimerStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	scheduler := NewTimerScheduler(store)
	scheduler.RegisterEngine("test", e)
	if err := store.Add(&TimerJob{ID: "old", Project: "test", SessionKey: qxRoute, Prompt: "STALE", ScheduledAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var next *Session
	func() {
		// A busy S1 skips the initial lock attempt. Block only the
		// append whose ownership check we want to exercise.
		mu, method := &e.interactiveMu, "queueMessageForBusySessionResult"
		if retry {
			mu, method = &e.rotationMu, "retryReleasedQueue"
		}
		mu.Lock()
		defer mu.Unlock()
		go func() { defer close(done); scheduler.executeJob("old") }()
		qxWaitCallers(t, method, 1)
		if retry {
			// The empty map produced busyQueueMissing while S1 was
			// current. Free S1 so only the ownership check rejects it.
			old.UnlockWithoutUpdate()
		}
		next = e.sessions.NewSession(qxRoute, "replacement")
		if !retry {
			e.interactiveStates[qxRoute] = &interactiveState{
				logicalSessionID: next.ID, platform: p,
				agentSession: &tfSession{a: a, events: make(chan Event, 4)},
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timer stuck")
	}
	restored, err := NewTimerStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	job := restored.Get("old")
	if job == nil || !job.Fired || job.FiredAt.IsZero() || job.LastError != `session "`+qxRoute+`" is busy` {
		t.Fatalf("expected terminal busy refusal on disk, got %+v", job)
	}
	restarted := NewTimerScheduler(restored)
	restarted.RegisterEngine("test", e)
	defer restarted.Stop()
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	if len(restored.ListPending()) != 0 || len(restarted.timers) != 0 {
		t.Fatal("stale timer scheduled again after restart")
	}
	res := httptest.NewRecorder()
	(&APIServer{timer: restarted}).handleTimerList(res, httptest.NewRequest(http.MethodGet, "/timer/list?project=test", nil))
	if res.Code != http.StatusOK || strings.Contains(res.Body.String(), "STALE") {
		t.Fatalf("refused timer listed as pending: %s", res.Body.String())
	}
	if next == old || next.Busy() || a.count.Load() != 0 || len(a.started) != 0 {
		t.Fatal("stale timer reached the replacement session")
	}
	if state := qxPrimary(e); state != nil {
		state.mu.Lock()
		defer state.mu.Unlock()
		if len(state.pendingMessages) != 0 {
			t.Fatalf("stale timer queued for replacement: %d pending", len(state.pendingMessages))
		}
	}
}

// The caller resolved S1 but has not yet reserved it. Switching to S2 must
// leave both the session and the empty interactive map untouched.
func TestQueueExecutorAcceptStaleFirstReservation(t *testing.T) {
	for _, kind := range []string{"human", "timer", "cron"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			old := e.sessions.GetOrCreateActive(qxRoute)
			accepted := 0
			result := make(chan error, 1)
			var current *Session
			func() {
				e.rotationMu.Lock()
				defer e.rotationMu.Unlock()
				go func() {
					switch kind {
					case "human":
						e.ReceiveMessage(p, &Message{SessionKey: qxRoute, Platform: "test", Content: "STALE", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { accepted++ }})
						result <- nil
					case "timer":
						result <- e.ExecuteTimerJob(&TimerJob{ID: "stale", SessionKey: qxRoute, Prompt: "STALE", Mute: true})
					case "cron":
						result <- e.ExecuteCronJob(&CronJob{ID: "stale", SessionKey: qxRoute, Prompt: "STALE", Mute: true})
					}
				}()
				qxWaitCallers(t, "tryLockSessionForQueueing", 1)
				current = e.sessions.NewSession(qxRoute, "replacement")
			}()
			select {
			case err := <-result:
				if kind == "human" {
					if accepted != 0 || !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
						t.Fatalf("accepted=%d replies=%q", accepted, p.getSent())
					}
				} else if err == nil || !strings.Contains(err.Error(), "is busy") {
					t.Fatalf("stale %s: %v", kind, err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("stale reservation blocked")
			}
			if old.Busy() || current.Busy() || qxPrimary(e) != nil || len(a.started) != 0 {
				t.Fatal("stale caller left a lock, placeholder or turn")
			}
		})
	}
}

func TestDrainOrphanedQueueAtomicReservation(t *testing.T) {
	for _, kind := range []string{"cold", "busy", "switching", "shutdown", "recalled"} {
		t.Run(kind, func(t *testing.T) {
			e, p, _ := qxEnv(t)
			s := e.sessions.GetOrCreateActive(qxRoute)
			try := func() bool {
				return e.tryLockSessionForQueueing(s, e.sessions, qxRoute, qxRoute, p, &Message{ReplyCtx: "reply"})
			}
			switch kind {
			case "busy":
				if !s.TryLock() {
					t.Fatal("busy fixture")
				}
				defer s.UnlockWithoutUpdate()
			case "switching":
				defer e.beginRotationLifecycle(qxRoute)()
			case "shutdown":
				e.cancel()
				if e.waitForSessionLock(func() bool { t.Error("tried after shutdown"); return true }, time.Second) {
					t.Fatal("acquired on shutdown")
				}
			}
			locked := false
			if kind == "recalled" {
				locked = e.waitForSessionLock(try, time.Second)
			} else {
				locked = try()
			}
			if locked {
				defer s.UnlockWithoutUpdate()
			}
			state := qxPrimary(e)
			if kind == "cold" || kind == "recalled" {
				if !locked || !s.Busy() || state == nil || !state.placeholder || state.platform != p || state.replyCtx != "reply" {
					t.Fatal("reservation did not publish queue")
				}
			} else if locked || state != nil {
				t.Fatal("rejected reservation published queue")
			}
		})
	}
}

func TestDrainOrphanedQueueShutdownRejectsFirstAppend(t *testing.T) {
	e, p, _ := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	if !s.TryLock() {
		t.Fatal("primary busy")
	}
	defer s.UnlockWithoutUpdate()
	e.ensureInteractiveStateForQueueing(qxRoute, p, nil)
	e.cancel()
	msg := &Message{SessionKey: qxRoute, Platform: "test", Content: "CANCELLED", OnAccepted: func() { t.Error("accepted after shutdown") }}
	if res := e.queueMessageForBusySessionResult(p, msg, qxRoute, s, e.sessions); res != busyQueueRejected {
		t.Fatalf("result=%v", res)
	}
	e.ReceiveMessage(p, msg)
	if len(qxPrimary(e).pendingMessages) > 0 || len(p.getSent()) != 0 {
		t.Fatal("shutdown queued or replied to human")
	}
}

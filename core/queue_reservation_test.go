package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const qxRoute = "test:chat:commander"

func qxPrimary(e *Engine) *interactiveState {
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	return e.interactiveStates[qxRoute]
}

func qxUntil(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("reservation did not reach expected state")
		}
		runtime.Gosched()
	}
}

func qxEndPatrol(t *testing.T, x *queueExecutor, side tfStart, active *Session, a *tfAgent) {
	t.Helper()
	side.s.finish("PATROL-DONE")
	qxUntil(t, func() bool {
		x.mu.Lock()
		defer x.mu.Unlock()
		return len(x.items) == 0 && (!active.Busy() || len(a.started) > 0)
	})
}

func TestQueueExecutorNewSessionDrainsTimersResidual(t *testing.T) {
	for _, kind := range []string{"failed_start", "failed_start_backlog", "cold_rotation", "recovering", "dead_backend"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			old := &interactiveState{platform: p, agent: a, logicalSessionID: active.ID, rotationRecovery: kind == "recovering"}
			if strings.HasPrefix(kind, "failed_start") {
				broken := &controllableAgent{startSessionFn: func(context.Context, string) (AgentSession, error) { return nil, errors.New("start failed") }}
				old = e.getOrCreateInteractiveStateWith(qxRoute, p, nil, active, e.sessions, broken, qxRoute)
				if old == nil || old.placeholder || old.agentSession != nil {
					t.Fatal("expected failed startup residue")
				}
			} else {
				e.interactiveStates[qxRoute] = old
			}
			old.goalSeq = 7
			old.lastCompletedUserMessageTimeMs = 123
			if kind == "failed_start_backlog" {
				old.pendingMessages = []queuedMessage{{platform: p, content: "EARLIER", msgSessionKey: qxRoute, msgPlatform: "test"}}
			}
			var idle, reader context.Context
			var permission *pendingPermission
			var deadClosed chan struct{}
			if kind == "dead_backend" {
				deadClosed = make(chan struct{})
				old.agentSession = &qxDeadCloseTrackSession{tfSession: &tfSession{closed: true}, onClose: func() { close(deadClosed) }}
				idle, old.agentSessionIdleCancel = context.WithCancel(t.Context())
				reader, old.unsolicitedCancel = context.WithCancel(t.Context())
				old.agentSessionIdleToken = 99
				done := make(chan struct{})
				defer close(done)
				old.unsolicitedDone = done
				permission = &pendingPermission{Resolved: make(chan struct{})}
				old.pending = permission
			}
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			qxFireTimer(t, e, qxRoute)
			reserved := qxPrimary(e)
			if kind == "recovering" {
				if reserved != old {
					t.Fatal("rotation recovery replaced")
				}
			} else if reserved != old {
				reserved.mu.Lock()
				valid := reserved.placeholder && reserved.goalSeq == 7 && reserved.lastCompletedUserMessageTimeMs == 123 &&
					reserved.rotationRouteKey == qxRoute && reserved.logicalSessionID == active.ID && reserved.agent == old.agent && reserved.eventsNeedResync
				reserved.mu.Unlock()
				old.mu.Lock()
				detached := old.stopped && old.pendingMessages == nil && old.agentSession == nil && old.pending == nil &&
					old.unsolicitedCancel == nil && old.unsolicitedDone == nil && old.agentSessionIdleCancel == nil && old.agentSessionIdleToken == 0
				old.mu.Unlock()
				if !valid || !detached {
					t.Fatal("incomplete primary handoff")
				}
				if permission != nil {
					if reader.Err() == nil || idle.Err() == nil {
						t.Fatal("reader or idle close still active")
					}
					select {
					case <-permission.Resolved:
					default:
						t.Fatal("unresolved permission")
					}
				}
				if deadClosed != nil {
					select {
					case <-deadClosed:
					case <-time.After(3 * time.Second):
						t.Fatal("dead backend Close() was not invoked asynchronously")
					}
				}
			}
			qxEndPatrol(t, x, side, active, a)
			if !active.Busy() {
				t.Fatalf("fired timer lost after patrol: %q", p.getSent())
			}
			if kind == "failed_start_backlog" {
				tfNext(t, a, "EARLIER").s.finish("PREVIOUS-DONE")
			}
			timer := tfNext(t, a, "FIRST")
			timer.s.finish("DELIVERED")
			qxUntil(t, func() bool { return !active.Busy() })
			if (kind != "recovering" && reserved == old) || timer.s == side.s || len(a.started) != 0 || !tfSaw(p.tfPlatform, "DELIVERED") {
				t.Fatal("timer not delivered once on recovered primary")
			}
		})
	}
}

func TestQueueExecutorNewSessionDrainsTimersCards(t *testing.T) {
	for _, kind := range []string{"select", "result", "provider"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			var del *deleteModeState
			var provider *pendingProviderAddState
			if kind == "provider" {
				provider = &pendingProviderAddState{}
				e.setPendingProviderAdd(qxRoute, provider)
			} else {
				del = e.getOrCreateDeleteModeState(qxRoute, p, nil)
				del.phase = kind
			}
			old := qxPrimary(e)
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			qxEndPatrol(t, x, side, active, a)
			state := qxPrimary(e)
			if state == nil {
				t.Fatal("empty patrol erased card")
			}
			state.mu.Lock()
			valid := state.placeholder && state.deleteMode == del && state.pendingProviderAdd == provider
			state.mu.Unlock()
			old.mu.Lock()
			transferred := old.deleteMode == nil && old.pendingProviderAdd == nil
			old.mu.Unlock()
			if !valid || old == state || !transferred {
				t.Fatal("card not retained on a usable placeholder")
			}
			// A timer that observed Busy may append just after the empty drain unlocked.
			err := e.queueScheduledForBusySession(p, &Message{SessionKey: qxRoute, Content: "LATE", Platform: "test"}, active, e.sessions, qxRoute, a, "")
			if !errors.Is(err, ErrQueuedForBusySession) {
				t.Fatalf("late timer: %v", err)
			}
			tfNext(t, a, "LATE").s.finish("DELIVERED")
			qxUntil(t, func() bool { return !active.Busy() })
			current := qxPrimary(e)
			if current == nil {
				t.Fatal("cold start lost primary")
			}
			current.mu.Lock()
			retained := current.deleteMode == del && current.pendingProviderAdd == provider
			current.mu.Unlock()
			if !retained || len(a.started) != 0 || !tfSaw(p.tfPlatform, "DELIVERED") {
				t.Fatal("card or timer lost during cold start")
			}
		})
	}
	t.Run("cleared", func(t *testing.T) {
		e, _, a := qxEnv(t)
		active := e.sessions.GetOrCreateActive(qxRoute)
		state := &interactiveState{placeholder: true, deleteMode: &deleteModeState{phase: "result"}}
		e.interactiveStates[qxRoute] = state
		x, side, _, _ := qxPatrol(t, e, a, qxRoute)
		qxEndPatrol(t, x, side, active, a)
		if qxPrimary(e) != state {
			t.Fatal("empty patrol erased result")
		}
		state.mu.Lock()
		state.deleteMode = nil
		state.mu.Unlock()
		x, side, _, _ = qxPatrol(t, e, a, qxRoute)
		qxEndPatrol(t, x, side, active, a)
		if qxPrimary(e) != nil {
			t.Fatal("cleared placeholder leaked")
		}
	})
}

func qxTryReserve(t *testing.T, e *Engine, beforeReserve func()) int {
	t.Helper()
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
	result := make(chan int, 1)
	go func() {
		_, code, _ := x.accept(queueTurnRequest{ItemID: "reserve", Project: "test", SessionKey: qxRoute, Prompt: "PATROL", NewSession: true})
		result <- code
	}()
	if beforeReserve != nil {
		beforeReserve()
	}
	var code int
	select {
	case code = <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("accept deadlocked")
	}
	if code == http.StatusAccepted {
		e.cancel()
		qxUntil(t, func() bool { x.mu.Lock(); defer x.mu.Unlock(); return len(x.items) == 0 })
	}
	return code
}

func TestQueueExecutorAcceptPrimaryGuards(t *testing.T) {
	for name, state := range map[string]*interactiveState{
		"switch":     {modelSwitch: &modelSwitchState{}},
		"tool_limit": {toolLimitStopped: true},
		"deleting":   {deleteMode: &deleteModeState{phase: "deleting"}},
		"finalizing": {rotationFinalizing: true},
		"stopped":    {stopped: true},
		"foreign":    {logicalSessionID: "different"},
	} {
		t.Run(name, func(t *testing.T) {
			e, _, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			e.interactiveStates[qxRoute] = state
			if code := qxTryReserve(t, e, nil); code != http.StatusConflict {
				t.Fatalf("accepted unsafe primary: HTTP %d", code)
			}
			if active.Busy() || qxPrimary(e) != state || state.patrolReserved || len(a.started) != 0 {
				t.Fatal("rejection mutated primary")
			}
		})
	}
}

func TestQueueExecutorAcceptRebind(t *testing.T) {
	e, p, a := qxEnv(t)
	gate := &qxAcceptGate{p, make(chan struct{}), make(chan struct{})}
	e.platforms = []Platform{gate}
	e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
	bind := func() *Session {
		dir := t.TempDir()
		ws := e.workspacePool.GetOrCreate(dir)
		manager := NewSessionManager(filepath.Join(dir, "sessions.json"))
		ws.mu.Lock()
		ws.agent, ws.sessions = a, manager
		ws.mu.Unlock()
		e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", dir)
		return manager.GetOrCreateActive(qxRoute)
	}
	first := bind()
	var second *Session
	code := qxTryReserve(t, e, func() {
		defer close(gate.release)
		select {
		case <-gate.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("accept did not resolve workspace")
		}
		second = bind()
	})
	if code != http.StatusConflict {
		t.Fatalf("stale /bind reservation: HTTP %d, want 409", code)
	}
	if first.Busy() || second.Busy() || len(e.interactiveStates) != 0 || len(a.started) != 0 {
		t.Fatal("cross-workspace reservation leaked")
	}
}

type qxRecallGate struct {
	*tqPlatform
	entered, release chan struct{}
}

func (p *qxRecallGate) IsMessageRecalled(ctx context.Context, _ any) (bool, error) {
	close(p.entered)
	select {
	case <-p.release:
	case <-ctx.Done():
	}
	return false, nil
}

// Both callers must actually observe an absent queue before we let either
// reserve it. A mutex wait isn't a durable block for testing/synctest. Observe
// the blocked frames instead of sleeping or adding hooks to production code.
func qxWaitCallers(t *testing.T, method string, n int) {
	t.Helper()
	buf := make([]byte, 1<<18)
	qxUntil(t, func() bool {
		size := runtime.Stack(buf, true)
		if size == len(buf) {
			buf = make([]byte, len(buf)*2)
			return false
		}
		return bytes.Count(buf[:size], []byte("(*Engine)."+method+"(")) >= n
	})
}

// Get returns a live pointer. Copy Fired under the same lock as MarkFired.
func qxTimerFired(store *TimerStore, id string) bool {
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, j := range store.jobs {
		if j.ID == id {
			return j.Fired
		}
	}
	return false
}

func TestDrainOrphanedQueueConcurrentRelease(t *testing.T) {
	for _, kind := range []string{"two_timers", "timer_and_human"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			store, err := NewTimerStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			scheduler := NewTimerScheduler(store)
			scheduler.RegisterEngine("test", e)
			ids := []string{"TIMER_ONE"}
			if kind == "two_timers" {
				ids = append(ids, "TIMER_TWO")
			}
			for _, id := range ids {
				if err := store.Add(&TimerJob{ID: id, Project: "test", SessionKey: qxRoute, Prompt: id}); err != nil {
					t.Fatal(err)
				}
			}
			var accepted atomic.Int32
			var wg sync.WaitGroup
			gate := &qxRecallGate{p, make(chan struct{}), make(chan struct{})}
			if kind == "timer_and_human" {
				state := qxPrimary(e)
				state.mu.Lock()
				state.platform, state.currentMessageID = gate, "previous"
				state.mu.Unlock()
				wg.Add(1)
				go func() {
					defer wg.Done()
					e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: qxRoute, Content: "HUMAN", MessageID: "HUMAN", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { accepted.Add(1) }})
				}()
				select {
				case <-gate.entered:
				case <-time.After(3 * time.Second):
					t.Fatal("human never saw busy")
				}
			}
			// Reproduce releaseRotationReservation's empty check and unlock
			// as one critical section. Both timer callers must see Busy before
			// removal; the human has already seen Busy at the recall gate.
			func() {
				e.rotationMu.Lock()
				defer e.rotationMu.Unlock()
				func() {
					e.interactiveMu.Lock()
					defer e.interactiveMu.Unlock()
					for _, id := range ids {
						wg.Add(1)
						go func() { defer wg.Done(); scheduler.executeJob(id) }()
					}
					qxWaitCallers(t, "queueMessageForBusySessionResult", len(ids))
					delete(e.interactiveStates, qxRoute)
					active.Unlock()
				}()
				close(gate.release)
				qxWaitCallers(t, "retryReleasedQueue", 2)
			}()
			first := tfNext(t, a, "")
			// Let the second caller either append or report rejection before
			// finishing the foreground turn; never depend on scheduling speed.
			qxUntil(t, func() bool {
				if (accepted.Load() > 0 && !strings.Contains(first.prompt, "HUMAN")) || tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
					return true
				}
				for _, id := range ids {
					if !strings.Contains(first.prompt, id) && qxTimerFired(store, id) {
						return true
					}
				}
				return false
			})
			first.s.finish("FIRST-DONE")
			qxUntil(t, func() bool { return !active.Busy() || len(a.started) > 0 })
			if len(a.started) > 0 {
				second := tfNext(t, a, "")
				second.s.finish("SECOND-DONE")
				other := "TIMER_TWO"
				if kind == "timer_and_human" {
					other = "HUMAN"
				}
				if !(strings.Contains(first.prompt, "TIMER_ONE") && strings.Contains(second.prompt, other) ||
					strings.Contains(second.prompt, "TIMER_ONE") && strings.Contains(first.prompt, other)) {
					t.Errorf("unexpected inputs %q / %q", first.prompt, second.prompt)
				}
			} else {
				t.Errorf("second request lost after %q", first.prompt)
			}
			wg.Wait()
			qxUntil(t, func() bool { return !active.Busy() })
			for _, id := range ids {
				if job := store.Get(id); !job.Fired || job.LastError != "" {
					t.Errorf("%s fired=%t error=%s", id, job.Fired, job.LastError)
				}
			}
			if kind == "timer_and_human" && (accepted.Load() != 1 || tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing))) {
				t.Errorf("human accepted=%d replies=%q", accepted.Load(), p.getSent())
			}
			if len(a.started) != 0 {
				t.Fatal("duplicate input")
			}
			// Restore the side turn's reservation for its normal cleanup.
			if !active.TryLock() {
				t.Fatal("primary still locked")
			}
			qxEndPatrol(t, x, side, active, a)
		})
	}
}

func TestDrainOrphanedQueueRetryState(t *testing.T) {
	for _, kind := range []string{"hot", "full", "dead", "stopped", "empty", "foreign", "shutdown"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			backend := &tfSession{a: a, events: make(chan Event, 4)}
			state := &interactiveState{agentSession: backend, platform: p, logicalSessionID: active.ID}
			want := "is busy"
			switch kind {
			case "full":
				e.maxQueuedMessages = 0
				want = "queue refused the prompt"
			case "dead":
				backend.closed = true
			case "stopped":
				state.stopped = true
			case "empty":
				state.agentSession = nil
			case "foreign":
				state.logicalSessionID = "another"
			case "shutdown":
				e.cancel()
			}
			result := make(chan error, 1)
			func() {
				e.rotationMu.Lock()
				defer e.rotationMu.Unlock()
				go func() {
					result <- e.queueScheduledForBusySession(p, &Message{Platform: "test", SessionKey: qxRoute, Content: "LATE"}, active, e.sessions, qxRoute, a, "")
				}()
				qxWaitCallers(t, "retryReleasedQueue", 1)
				e.interactiveMu.Lock()
				e.interactiveStates[qxRoute] = state
				e.interactiveMu.Unlock()
			}()
			err := <-result
			if kind == "hot" {
				if !errors.Is(err, ErrQueuedForBusySession) {
					t.Fatalf("winner already unlocked: %v", err)
				}
				tfNext(t, a, "LATE").s.finish("DELIVERED")
				qxUntil(t, func() bool { return !active.Busy() })
			} else if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("unexpected retry result: %v", err)
			}
			state.mu.Lock()
			defer state.mu.Unlock()
			if active.Busy() || len(state.pendingMessages) != 0 || len(a.started) != 0 {
				t.Fatal("incorrect queue acceptance")
			}
		})
	}
}

type qxEnqueuePlatform struct {
	*tqPlatform
	check func()
}

func (p *qxEnqueuePlatform) Reply(ctx context.Context, replyCtx any, content string) error {
	p.check()
	return p.tqPlatform.Reply(ctx, replyCtx, content)
}

func TestDrainOrphanedQueueCallbacksUnlocked(t *testing.T) {
	for _, full := range []bool{false, true} {
		name := "accepted"
		if full {
			name = "full"
		}
		t.Run(name, func(t *testing.T) {
			e, p, _ := qxEnv(t)
			if full {
				e.maxQueuedMessages = 0
			}
			state := &interactiveState{placeholder: true}
			e.interactiveStates[qxRoute] = state
			calls := 0
			check := func() {
				calls++
				for _, mu := range []*sync.Mutex{&e.rotationMu, &e.interactiveMu, &state.mu} {
					if !mu.TryLock() {
						t.Error("enqueue callback or reply ran under lock")
						return
					}
					mu.Unlock()
				}
			}
			platform := &qxEnqueuePlatform{p, check}
			msg := &Message{SessionKey: qxRoute, Content: "queued", OnAccepted: check}
			if !e.queueMessageForBusySession(platform, msg, qxRoute) {
				t.Fatal("not handled")
			}
			if full && calls != 1 || !full && (calls != 2 || msg.OnAccepted != nil) {
				t.Fatalf("callbacks=%d", calls)
			}
		})
	}
}

// The primary can be released and used by a fast foreground turn while an
// earlier human input is still checking recall. Its retry must drain a hot
// winner itself, or report only queue-full when that winner cannot accept it.
func TestDrainOrphanedQueueHumanAfterRelease(t *testing.T) {
	for _, kind := range []string{"hot", "full", "empty"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			gate := &qxRecallGate{p, make(chan struct{}), make(chan struct{})}
			old := qxPrimary(e)
			old.mu.Lock()
			old.platform, old.currentMessageID = gate, "previous"
			old.mu.Unlock()
			accepted := 0
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: qxRoute, MessageID: "late", Content: "HUMAN", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { accepted++ }})
			}()
			select {
			case <-gate.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("missing busy observation")
			}
			qxEndPatrol(t, x, side, active, a)
			if qxPrimary(e) != nil || active.Busy() {
				t.Fatal("primary queue not released")
			}
			p.clearSent()
			winner := &interactiveState{platform: p, logicalSessionID: active.ID}
			if kind != "empty" {
				winner.agentSession = &tfSession{a: a, events: make(chan Event, 4)}
			}
			if kind == "full" {
				e.maxQueuedMessages = 0
			}
			func() {
				e.rotationMu.Lock()
				defer e.rotationMu.Unlock()
				close(gate.release)
				qxWaitCallers(t, "retryReleasedQueue", 1)
				e.interactiveMu.Lock()
				e.interactiveStates[qxRoute] = winner
				e.interactiveMu.Unlock()
			}()
			select {
			case <-returned:
			case <-time.After(3 * time.Second):
				t.Fatal("input blocked")
			}
			if kind == "hot" {
				if accepted != 1 || tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
					t.Fatalf("accepted=%d replies=%q", accepted, p.getSent())
				}
				tfNext(t, a, "HUMAN").s.finish("DELIVERED")
				qxUntil(t, func() bool { return !active.Busy() })
			} else {
				want := e.i18n.T(MsgPreviousProcessing)
				if kind == "full" {
					want = fmt.Sprintf(e.i18n.T(MsgQueueFull), 0)
				}
				if got := p.getSent(); accepted != 0 || len(got) != 1 || got[0] != want {
					t.Fatalf("accepted=%d replies=%q, want %q", accepted, got, want)
				}
			}
			winner.mu.Lock()
			defer winner.mu.Unlock()
			if active.Busy() || len(a.started) != 0 || len(winner.pendingMessages) != 0 {
				t.Fatal("orphan or duplicate after release")
			}
		})
	}
}

type qxDeadCloseTrackSession struct {
	*tfSession
	onClose func()
	once    sync.Once
}

func (s *qxDeadCloseTrackSession) Close() error {
	if s.onClose != nil {
		s.once.Do(s.onClose)
	}
	return s.tfSession.Close()
}

func TestQueueExecutorDeleteOrSwitchCleansOrphanReservation(t *testing.T) {
	for _, kind := range []string{"hot_delete_by_id", "hot_switch_session", "cold_placeholder_delete_by_id", "release_rotation_reservation_delete_by_id"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			s1 := e.sessions.GetOrCreateActive(qxRoute)

			var closedCh chan struct{}
			if kind != "cold_placeholder_delete_by_id" {
				closedCh = make(chan struct{})
				live := &qxDeadCloseTrackSession{
					tfSession: &tfSession{id: "hot-s1", a: a, events: make(chan Event, 4)},
					onClose:   func() { close(closedCh) },
				}
				e.interactiveMu.Lock()
				e.interactiveStates[qxRoute] = &interactiveState{
					agentSession:     live,
					agent:            a,
					platform:         p,
					replyCtx:         tfContext{"chat", "", "root"},
					logicalSessionID: s1.ID,
				}
				e.interactiveMu.Unlock()
			}

			if kind == "release_rotation_reservation_delete_by_id" {
				if !s1.TryLock() {
					t.Fatal("lock s1")
				}
				e.interactiveMu.Lock()
				e.interactiveStates[qxRoute].patrolReserved = true
				e.interactiveMu.Unlock()
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 := e.sessions.GetOrCreateActive(qxRoute)
				e.releaseRotationReservation(s1, e.sessions, qxRoute)
				if s1.Busy() {
					t.Fatal("deleted session still locked")
				}
				select {
				case <-closedCh:
				case <-time.After(3 * time.Second):
					t.Fatal("orphan hot backend was not closed")
				}
				qxUntil(t, func() bool {
					e.interactiveMu.Lock()
					defer e.interactiveMu.Unlock()
					return e.interactiveStates[qxRoute] == nil
				})
				binding := e.snapshotQueueBinding(qxRoute)
				st, code, err := e.reserveQueueSession(queueTurnRequest{SessionKey: qxRoute, NewSession: true}, e.sessions, s2, p, tfContext{"chat", "", "root"}, qxRoute, "", binding)
				if err != nil || code != http.StatusAccepted || st == nil {
					t.Fatalf("reserve on s2 after orphan cleanup: code=%d err=%v", code, err)
				}
				s2.Unlock()
				return
			}

			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			var s2 *Session
			if kind == "hot_switch_session" {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession: %v", err)
				}
			} else {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			}
			side.s.finish("PATROL-DONE")
			qxWaitReported(t, x)

			qxUntil(t, func() bool { return !s1.Busy() })
			if closedCh != nil {
				select {
				case <-closedCh:
				case <-time.After(3 * time.Second):
					t.Fatal("orphan hot backend was not closed after patrol")
				}
			}
			qxUntil(t, func() bool {
				e.interactiveMu.Lock()
				defer e.interactiveMu.Unlock()
				return e.interactiveStates[qxRoute] == nil
			})
			binding := e.snapshotQueueBinding(qxRoute)
			st, code, err := e.reserveQueueSession(queueTurnRequest{SessionKey: qxRoute, NewSession: true}, e.sessions, s2, p, tfContext{"chat", "", "root"}, qxRoute, "", binding)
			if err != nil || code != http.StatusAccepted || st == nil {
				t.Fatalf("reserve on replacement session s2: code=%d err=%v (permanent 409 regression)", code, err)
			}
			s2.Unlock()
		})
	}
}

// While the orphan cleanup of an already-preempted s1 is blocked in the old
// backend's Close, s2 must never adopt the fenced state, silently accept a
// message through OnAccepted, or run s1's queued work. After cleanup finishes
// s2 runs normally.
func TestQueueExecutorOrphanCleanupWindowDoesNotBindReplacementSession(t *testing.T) {
	for _, kind := range []string{"delete_by_id", "switch_session"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			s1 := e.sessions.GetOrCreateActive(qxRoute)
			closedCh := make(chan struct{})
			blockClose := make(chan struct{})
			live := &qxDeadCloseTrackSession{
				tfSession: &tfSession{id: "hot-s1", a: a, events: make(chan Event, 4)},
				onClose: func() {
					close(closedCh)
					<-blockClose
				},
			}
			orphan := &interactiveState{
				agentSession:     live,
				agent:            a,
				platform:         p,
				replyCtx:         tfContext{"chat", "", "root"},
				logicalSessionID: s1.ID,
				patrolReserved:   true,
				pendingMessages: []queuedMessage{{
					platform:      p.tfPlatform,
					replyCtx:      tfContext{"chat", "", "root"},
					content:       "S1-QUEUED",
					messageID:     "S1-QUEUED",
					msgSessionKey: qxRoute,
					msgPlatform:   "test",
				}},
			}
			e.interactiveMu.Lock()
			e.interactiveStates[qxRoute] = orphan
			e.interactiveMu.Unlock()

			var s2 *Session
			if kind == "delete_by_id" {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			} else {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession: %v", err)
				}
			}
			if s2.ID == s1.ID {
				t.Fatalf("replacement session reused id %q", s1.ID)
			}

			if !s1.TryLock() {
				t.Fatal("lock s1")
			}
			go e.releaseRotationReservation(s1, e.sessions, qxRoute)
			qxSignal(t, closedCh)

			// Cleanup is now blocked inside the old backend's Close while the
			// fenced orphan state is still registered under the route.
			if got := qxPrimary(e); got != orphan {
				t.Fatalf("orphan no longer registered while cleanup is in flight: %v", got)
			}
			orphan.mu.Lock()
			stopped, reserved := orphan.stopped, orphan.patrolReserved
			orphan.mu.Unlock()
			if !stopped || reserved {
				t.Fatalf("orphan fence: stopped=%v patrolReserved=%v", stopped, reserved)
			}
			if !tfSaw(p.tfPlatform, "session reset") {
				t.Fatalf("queued s1 message was not dropped during cleanup: %q", p.getSent())
			}
			p.clearSent()

			var accepted atomic.Int32
			done := make(chan struct{})
			go func() {
				defer close(done)
				e.ReceiveMessage(p.tfPlatform, &Message{
					Platform: "test", SessionKey: qxRoute, MessageID: "S2-LIVE", Content: "S2-LIVE",
					UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
					OnAccepted: func() { accepted.Add(1) },
				})
			}()
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Fatal("s2 message blocked during orphan cleanup window")
			}
			if accepted.Load() != 0 {
				t.Fatal("s2 message accepted while the s1 orphan cleanup is in flight")
			}
			if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
				t.Fatalf("s2 replies=%q, want previous-processing", p.getSent())
			}
			if len(a.started) != 0 {
				t.Fatal("s2 adopted the orphaned reservation or stole s1 queued work")
			}
			if s2.Busy() {
				t.Fatal("rejected s2 message left the session locked")
			}
			if got := qxPrimary(e); got != orphan {
				t.Fatalf("orphan removed before cleanup finished: %v", got)
			}

			close(blockClose)
			qxUntil(t, func() bool {
				return qxPrimary(e) == nil && !s1.Busy() && !live.Alive()
			})

			tfSend(e, p.tfPlatform, "", "S2-AFTER")
			tfNext(t, a, "S2-AFTER").s.finish("S2-DONE")
			qxUntil(t, func() bool { return !s2.Busy() })
			if len(a.started) != 0 {
				t.Fatal("queued s1 work was replayed on s2")
			}
		})
	}

	t.Run("detach_expected_strictness", func(t *testing.T) {
		e, _, a := qxEnv(t)
		newState := func(id string, queued bool) *interactiveState {
			st := &interactiveState{logicalSessionID: id, patrolReserved: true, agent: a}
			if queued {
				st.pendingMessages = []queuedMessage{{content: "Q"}}
			}
			return st
		}
		install := func(key string, st *interactiveState) {
			e.interactiveMu.Lock()
			e.interactiveStates[key] = st
			e.interactiveMu.Unlock()
		}
		detach := func(key, sessionID string, expected *interactiveState) *interactiveState {
			e.interactiveMu.Lock()
			defer e.interactiveMu.Unlock()
			return e.detachOrphanedReservationLocked(key, sessionID, expected)
		}
		registered := func(key string) *interactiveState {
			e.interactiveMu.Lock()
			defer e.interactiveMu.Unlock()
			return e.interactiveStates[key]
		}
		snapshot := func(st *interactiveState) (bool, bool) {
			st.mu.Lock()
			defer st.mu.Unlock()
			return st.stopped, st.patrolReserved
		}

		// A nil expected caller must strictly match logicalSessionID: an
		// unassigned fresh state can never be detached by another session.
		stA := newState("", false)
		install(qxRoute+"#a", stA)
		if got := detach(qxRoute+"#a", "other-session", nil); got != nil {
			t.Fatal("nil-expected detach matched an unassigned state")
		}
		if stopped, reserved := snapshot(stA); stopped || !reserved || registered(qxRoute+"#a") != stA {
			t.Fatal("unassigned state was fenced by a foreign session")
		}

		// A pointer mismatch must also refuse.
		stB := newState("sess-x", false)
		install(qxRoute+"#b", stB)
		if got := detach(qxRoute+"#b", "sess-x", &interactiveState{}); got != nil {
			t.Fatal("pointer mismatch detached the registered state")
		}
		if stopped, reserved := snapshot(stB); stopped || !reserved || registered(qxRoute+"#b") != stB {
			t.Fatal("pointer mismatch mutated the registered state")
		}

		// The exact expected pointer may have no logicalSessionID yet.
		stC := newState("", false)
		install(qxRoute+"#c", stC)
		if got := detach(qxRoute+"#c", "sess-x", stC); got != nil {
			t.Fatal("empty expected state should be deleted inline, not cleaned")
		}
		if stopped, reserved := snapshot(stC); !stopped || reserved || registered(qxRoute+"#c") != nil {
			t.Fatal("empty expected state was not fenced and deleted")
		}

		// Expected pointer with payload is fenced and handed to cleanup.
		stD := newState("sess-x", true)
		install(qxRoute+"#d", stD)
		if got := detach(qxRoute+"#d", "sess-x", stD); got != stD {
			t.Fatalf("expected state with queued payload = %v, want state", got)
		}
		if stopped, reserved := snapshot(stD); !stopped || reserved || registered(qxRoute+"#d") != stD {
			t.Fatal("expected state with payload was not fenced for cleanup")
		}

		// An assigned expected state must still match the session being detached.
		stE := newState("other-sess", true)
		install(qxRoute+"#e", stE)
		if got := detach(qxRoute+"#e", "sess-x", stE); got != nil {
			t.Fatal("expected detach ignored a mismatched logicalSessionID")
		}
		if stopped, reserved := snapshot(stE); stopped || !reserved || registered(qxRoute+"#e") != stE {
			t.Fatal("mismatched expected state was mutated")
		}

		// Nil-expected strict match fences and returns a payload state.
		stF := newState("sess-x", true)
		install(qxRoute+"#f", stF)
		if got := detach(qxRoute+"#f", "sess-x", nil); got != stF {
			t.Fatalf("strict match with payload = %v, want state", got)
		}
		if stopped, reserved := snapshot(stF); !stopped || reserved || registered(qxRoute+"#f") != stF {
			t.Fatal("strict matched payload state was not fenced")
		}

		// Nil-expected strict match with an empty state is deleted inline.
		stG := newState("sess-x", false)
		install(qxRoute+"#g", stG)
		if got := detach(qxRoute+"#g", "sess-x", nil); got != nil {
			t.Fatal("strict match empty state should be deleted inline")
		}
		if stopped, reserved := snapshot(stG); !stopped || reserved || registered(qxRoute+"#g") != nil {
			t.Fatal("strict matched empty state was not fenced and deleted")
		}
	})
}

// A center queue turn with NewSession=false sends its visible prompt copy
// before entering the placeholder start path. If DeleteByID or SwitchSession
// replaces the main session during that window, the old reservation must be
// fenced, its backend and queue cleaned, patrolReserved cleared, and s2 able
// to accept immediately afterwards.
func TestQueueExecutorNewSessionFalseDeleteOrSwitchCleansReservation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		hot           bool
		switchSession bool
	}{
		{"hot_delete_by_id", true, false},
		{"hot_switch_session", true, true},
		{"cold_queue_delete_by_id", false, false},
		{"cold_queue_switch_session", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			gate := &qxPromptGate{tqPlatform: p, entered: make(chan struct{}), release: make(chan struct{})}
			e.platforms = []Platform{gate}
			s1 := e.sessions.GetOrCreateActive(qxRoute)
			closedCh := make(chan struct{})
			old := &interactiveState{
				agent:            a,
				platform:         gate,
				replyCtx:         tfContext{"chat", "", "root"},
				logicalSessionID: s1.ID,
			}
			var live *qxDeadCloseTrackSession
			if tc.hot {
				live = &qxDeadCloseTrackSession{
					tfSession: &tfSession{id: "hot-s1", a: a, events: make(chan Event, 4)},
					onClose:   func() { close(closedCh) },
				}
				old.agentSession = live
			} else {
				old.placeholder = true
				old.eventsNeedResync = true
				old.pendingMessages = []queuedMessage{{
					platform:      p.tfPlatform,
					replyCtx:      tfContext{"chat", "", "root"},
					content:       "COLD-Q",
					messageID:     "COLD-Q",
					msgSessionKey: qxRoute,
					msgPlatform:   "test",
				}}
			}
			e.interactiveMu.Lock()
			e.interactiveStates[qxRoute] = old
			e.interactiveMu.Unlock()

			newExec := func() *queueExecutor {
				return newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
			}
			x := newExec()
			_, code, err := x.accept(queueTurnRequest{
				ItemID: "q_visible", Project: "test", SessionKey: qxRoute,
				Prompt: "VISIBLE", Visible: true,
			})
			if err != nil || code != http.StatusAccepted {
				t.Fatalf("accept: code=%d err=%v", code, err)
			}
			qxSignal(t, gate.entered)
			old.mu.Lock()
			if tc.hot {
				if !old.patrolReserved {
					old.mu.Unlock()
					t.Fatal("hot reservation not marked patrolReserved on accept")
				}
				if old.agentSession == nil || !old.agentSession.Alive() {
					old.mu.Unlock()
					t.Fatal("hot backend not alive before preemption")
				}
			} else {
				if old.patrolReserved {
					old.mu.Unlock()
					t.Fatal("cold placeholder kept patrolReserved after accept")
				}
				old.patrolReserved = true
			}
			old.mu.Unlock()

			var s2 *Session
			if tc.switchSession {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession: %v", err)
				}
			} else {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			}
			if s2.ID == s1.ID {
				t.Fatalf("replacement session reused id %q", s1.ID)
			}
			p.clearSent()
			close(gate.release)

			if tc.hot {
				qxSignal(t, closedCh)
			} else {
				qxUntil(t, func() bool { return tfSaw(p.tfPlatform, "session reset") })
			}
			qxUntil(t, func() bool {
				e.interactiveMu.Lock()
				defer e.interactiveMu.Unlock()
				return e.interactiveStates[qxRoute] == nil
			})
			qxUntil(t, func() bool { return !s1.Busy() })
			qxWaitReported(t, x)

			old.mu.Lock()
			stopped, reserved, pending, backend := old.stopped, old.patrolReserved, len(old.pendingMessages), old.agentSession
			old.mu.Unlock()
			if !stopped || reserved || pending != 0 || backend != nil {
				t.Fatalf("old reservation not cleaned: stopped=%v patrolReserved=%v pending=%d backend=%v", stopped, reserved, pending, backend)
			}
			if tc.hot && live.Alive() {
				t.Fatal("old backend still alive after cleanup")
			}
			if len(a.started) != 0 {
				t.Fatal("orphaned visible turn started a backend")
			}

			x2 := newExec()
			_, code, err = x2.accept(queueTurnRequest{
				ItemID: "q_s2", Project: "test", SessionKey: qxRoute,
				Prompt: "S2-VISIBLE",
			})
			if err != nil || code != http.StatusAccepted {
				t.Fatalf("s2 accept after cleanup: code=%d err=%v (409 regression)", code, err)
			}
			tfNext(t, a, "S2-VISIBLE").s.finish("S2-DONE")
			qxUntil(t, func() bool { return !s2.Busy() })
			qxWaitReported(t, x2)
		})
	}
}

// While s1's reservation is still in flight (a cold placeholder holding queued
// work, or a hot patrolReserved state blocked in platform.Send before it
// reaches detachOrphanedReservationLocked), DeleteByID or SwitchSession hands
// the route to s2. A message from s2 must be rejected as previous-processing
// without binding to st1, firing OnAccepted, or stealing s1's queue. Once the
// s1 cleanup fence completes, s2 runs normally with clean history.
func TestDeleteOrSwitchDuringInFlightReservationDoesNotStealOrBindS2(t *testing.T) {
	for _, tc := range []struct {
		name          string
		hot           bool
		switchSession bool
	}{
		{"cold_placeholder_delete_by_id", false, false},
		{"cold_placeholder_switch_session", false, true},
		{"hot_patrol_delete_by_id", true, false},
		{"hot_patrol_switch_session", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			s1 := e.sessions.GetOrCreateActive(qxRoute)
			queued := queuedMessage{
				platform:      p.tfPlatform,
				replyCtx:      tfContext{"chat", "", "root"},
				content:       "S1-QUEUED",
				messageID:     "S1-QUEUED",
				msgSessionKey: qxRoute,
				msgPlatform:   "test",
			}
			st := &interactiveState{
				agent:            a,
				platform:         p,
				replyCtx:         tfContext{"chat", "", "root"},
				logicalSessionID: s1.ID,
				eventsNeedResync: true,
				pendingMessages:  []queuedMessage{queued},
			}
			var gate *qxPromptGate
			var live *qxDeadCloseTrackSession
			if tc.hot {
				gate = &qxPromptGate{tqPlatform: p, entered: make(chan struct{}), release: make(chan struct{})}
				e.platforms = []Platform{gate}
				live = &qxDeadCloseTrackSession{
					tfSession: &tfSession{id: "hot-s1", a: a, events: make(chan Event, 4)},
					onClose:   func() {},
				}
				st.agentSession = live
				st.platform = gate
			} else {
				st.placeholder = true
				if !s1.TryLock() {
					t.Fatal("lock s1")
				}
			}
			e.interactiveMu.Lock()
			e.interactiveStates[qxRoute] = st
			e.interactiveMu.Unlock()

			if tc.hot {
				x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
				if _, code, err := x.accept(queueTurnRequest{ItemID: "q_visible", Project: "test", SessionKey: qxRoute, Prompt: "VISIBLE", Visible: true}); err != nil || code != http.StatusAccepted {
					t.Fatalf("accept: code=%d err=%v", code, err)
				}
				qxSignal(t, gate.entered)
				st.mu.Lock()
				reserved := st.patrolReserved
				st.mu.Unlock()
				if !reserved {
					t.Fatal("hot reservation not marked patrolReserved before switch")
				}
			}

			var s2 *Session
			if tc.switchSession {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession: %v", err)
				}
			} else {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			}
			if s2.ID == s1.ID {
				t.Fatalf("replacement session reused id %q", s1.ID)
			}
			p.clearSent()

			var accepted atomic.Int32
			done := make(chan struct{})
			go func() {
				defer close(done)
				e.ReceiveMessage(p.tfPlatform, &Message{
					Platform: "test", SessionKey: qxRoute, MessageID: "S2-LIVE", Content: "S2-LIVE",
					UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
					OnAccepted: func() { accepted.Add(1) },
				})
			}()
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Fatal("s2 message blocked while the s1 reservation is in flight")
			}
			if accepted.Load() != 0 {
				t.Fatal("s2 message accepted while the s1 reservation is in flight")
			}
			if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
				t.Fatalf("s2 replies=%q, want previous-processing", p.getSent())
			}
			if s2.Busy() {
				t.Fatal("rejected s2 message left the replacement session locked")
			}
			if got := qxPrimary(e); got != st {
				t.Fatalf("in-flight s1 reservation replaced during window: %v", got)
			}
			st.mu.Lock()
			logical := st.logicalSessionID
			pending := append([]queuedMessage(nil), st.pendingMessages...)
			st.mu.Unlock()
			if logical != s1.ID {
				t.Fatalf("s2 rebound st1 logicalSessionID: %q, want %q", logical, s1.ID)
			}
			if len(pending) != 1 || pending[0].content != "S1-QUEUED" {
				t.Fatalf("s1 queued message stolen or changed: %+v", pending)
			}
			if len(a.started) != 0 {
				t.Fatal("s2 started a backend on the in-flight s1 reservation")
			}

			// Complete s1's exit fence and cleanup.
			if tc.hot {
				close(gate.release)
			} else {
				go e.releaseRotationReservation(s1, e.sessions, qxRoute)
			}
			qxUntil(t, func() bool {
				return qxPrimary(e) == nil && !s1.Busy() && !liveAlive(live)
			})

			// s2 now works normally and neither its nor s1's history crosses over.
			tfSend(e, p.tfPlatform, "", "S2-AFTER")
			tfNext(t, a, "S2-AFTER").s.finish("S2-DONE")
			qxUntil(t, func() bool { return !s2.Busy() })
			for _, h := range s2.GetHistory(0) {
				if strings.Contains(h.Content, "S1-QUEUED") || strings.Contains(h.Content, "S2-LIVE") {
					t.Fatalf("rejected in-flight message leaked into s2 history: %+v", h)
				}
			}
			if len(s2.GetHistory(0)) == 0 {
				t.Fatal("s2 turn did not record history")
			}
			if old := e.sessions.FindByID(s1.ID); old != nil {
				for _, h := range old.GetHistory(0) {
					if strings.Contains(h.Content, "S2-AFTER") {
						t.Fatalf("s2 turn leaked into s1 history: %+v", h)
					}
				}
			}
		})
	}
}

func liveAlive(live *qxDeadCloseTrackSession) bool {
	return live != nil && live.Alive()
}

// A normal hot foreground turn on s1 carries none of the indirect reservation
// flags (patrolReserved/placeholder/rotationRecovery/pending). After
// DeleteByID or SwitchSession hands the route to s2, s2 must not be accepted
// (no OnAccepted, previous-processing reply) while s1 still owns the turn;
// once s1 finishes and its stale-ownership fence cleans up, s2 runs normally
// without any history crossover.
func TestNormalHotTurnDeleteOrSwitchDoesNotAcceptOrDropS2(t *testing.T) {
	for _, kind := range []string{"delete_by_id", "switch_session"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			s1 := e.sessions.GetOrCreateActive(qxRoute)
			tfSend(e, p.tfPlatform, "", "S1-TURN")
			turn := tfNext(t, a, "S1-TURN")
			qxUntil(t, func() bool { return s1.Busy() })
			st := qxPrimary(e)
			if st == nil {
				t.Fatal("no primary state for the hot turn")
			}
			st.mu.Lock()
			normal := st.logicalSessionID == s1.ID && st.logicalSession == s1 &&
				!st.patrolReserved && !st.placeholder && !st.rotationRecovery && len(st.pendingMessages) == 0
			st.mu.Unlock()
			if !normal {
				t.Fatal("expected a normal hot turn with none of the indirect reservation flags set")
			}

			var s2 *Session
			if kind == "delete_by_id" {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			} else {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession: %v", err)
				}
			}
			if s2.ID == s1.ID {
				t.Fatalf("replacement session reused id %q", s1.ID)
			}
			p.clearSent()
			var accepted atomic.Int32
			done := make(chan struct{})
			go func() {
				defer close(done)
				e.ReceiveMessage(p.tfPlatform, &Message{
					Platform: "test", SessionKey: qxRoute, MessageID: "S2-LIVE", Content: "S2-LIVE",
					UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
					OnAccepted: func() { accepted.Add(1) },
				})
			}()
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Fatal("s2 message blocked while the s1 turn is in flight")
			}
			if accepted.Load() != 0 {
				t.Fatal("s2 message accepted while the s1 turn is still in flight")
			}
			if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
				t.Fatalf("s2 replies=%q, want previous-processing", p.getSent())
			}
			if s2.Busy() {
				t.Fatal("rejected s2 message left the replacement session locked")
			}
			st.mu.Lock()
			logical := st.logicalSessionID
			pending := len(st.pendingMessages)
			st.mu.Unlock()
			if logical != s1.ID || pending != 0 {
				t.Fatalf("s2 mutated the in-flight state: logical=%q pending=%d", logical, pending)
			}
			if len(a.started) != 0 {
				t.Fatal("s2 started a backend while the s1 turn was in flight")
			}

			// Finish s1's turn: its stale ownership branch fences and cleans the state.
			turn.s.finish("S1-DONE")
			qxUntil(t, func() bool { return qxPrimary(e) == nil && !s1.Busy() })

			var accepted2 atomic.Int32
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S2-AFTER", Content: "S2-AFTER",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { accepted2.Add(1) },
			})
			if accepted2.Load() != 1 {
				t.Fatal("s2 message not accepted after the s1 turn finished")
			}
			tfNext(t, a, "S2-AFTER").s.finish("S2-DONE")
			qxUntil(t, func() bool { return !s2.Busy() })
			if len(s2.GetHistory(0)) == 0 {
				t.Fatal("s2 turn did not record history")
			}
			for _, h := range s2.GetHistory(0) {
				if strings.Contains(h.Content, "S1-TURN") {
					t.Fatalf("s1 turn leaked into s2 history: %+v", h)
				}
			}
			if old := e.sessions.FindByID(s1.ID); old != nil {
				for _, h := range old.GetHistory(0) {
					if strings.Contains(h.Content, "S2-") {
						t.Fatalf("s2 turn leaked into s1 history: %+v", h)
					}
				}
			}
		})
	}
}

// After s1 becomes idle with a retained shell (toolLimitStopped with
// rotationRecovery, or a card-state placeholder carrying deleteMode), a
// SwitchSession/DeleteByID to s2 must not trap s2 behind previous-processing
// or 409: a plain message and a center queue accept both start cleanly on s2
// without inheriting s1's deleteMode/toolLimitStopped.
func TestIdleToolLimitAndCardShellSwitchAllowsS2AndQueueAccept(t *testing.T) {
	cases := []struct {
		name          string
		cardShell     bool
		switchSession bool
		viaQueue      bool
	}{
		{"tool_limit_switch_receive", false, true, false},
		{"tool_limit_switch_queue", false, true, true},
		{"tool_limit_delete_receive", false, false, false},
		{"tool_limit_delete_queue", false, false, true},
		{"card_shell_switch_receive", true, true, false},
		{"card_shell_switch_queue", true, true, true},
		{"card_shell_delete_receive", true, false, false},
		{"card_shell_delete_queue", true, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			s1 := e.sessions.GetOrCreateActive(qxRoute)
			if tc.cardShell {
				e.getOrCreateDeleteModeState(qxRoute, p, tfContext{"chat", "", "root"})
				x, side, _, _ := qxPatrol(t, e, a, qxRoute)
				qxEndPatrol(t, x, side, s1, a)
			} else {
				e.SetMaxToolStepsPerTurn(1)
				tfSend(e, p.tfPlatform, "", "S1-LIMIT")
				turn := tfNext(t, a, "S1-LIMIT")
				for range 2 {
					turn.s.events <- Event{Type: EventToolUse, ToolName: "fixture"}
				}
				qxUntil(t, func() bool { return !s1.Busy() })
			}
			if s1.Busy() {
				t.Fatal("s1 still busy after idle shell setup")
			}
			shell := qxPrimary(e)
			if shell == nil {
				t.Fatal("idle shell missing")
			}
			shell.mu.Lock()
			if tc.cardShell {
				if !shell.placeholder || shell.deleteMode == nil || shell.agentSession != nil || shell.logicalSessionID != s1.ID || shell.logicalSession != s1 {
					shell.mu.Unlock()
					t.Fatal("expected an idle card-state shell owned by s1")
				}
			} else if !shell.toolLimitStopped || !shell.rotationRecovery || shell.agentSession != nil || shell.logicalSessionID != s1.ID || shell.logicalSession != s1 {
				shell.mu.Unlock()
				t.Fatal("expected an idle tool-limit shell owned by s1")
			}
			shell.mu.Unlock()

			var s2 *Session
			if tc.switchSession {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession: %v", err)
				}
			} else {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			}
			if s2.ID == s1.ID {
				t.Fatalf("replacement session reused id %q", s1.ID)
			}

			if tc.viaQueue {
				x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
				_, code, err := x.accept(queueTurnRequest{ItemID: "q_s2", Project: "test", SessionKey: qxRoute, Prompt: "S2-QUEUE"})
				if err != nil || code != http.StatusAccepted {
					t.Fatalf("s2 accept after idle shell: code=%d err=%v (409 regression)", code, err)
				}
				tfNext(t, a, "S2-QUEUE").s.finish("S2-DONE")
				qxUntil(t, func() bool { return !s2.Busy() })
				qxWaitReported(t, x)
			} else {
				var accepted atomic.Int32
				e.ReceiveMessage(p.tfPlatform, &Message{
					Platform: "test", SessionKey: qxRoute, MessageID: "S2-MSG", Content: "S2-MSG",
					UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
					OnAccepted: func() { accepted.Add(1) },
				})
				if accepted.Load() != 1 {
					t.Fatalf("s2 message not accepted after idle shell (replies=%q)", p.getSent())
				}
				tfNext(t, a, "S2-MSG").s.finish("S2-DONE")
				qxUntil(t, func() bool { return !s2.Busy() })
			}

			cur := qxPrimary(e)
			if cur == nil || cur == shell {
				t.Fatalf("s2 did not install a fresh primary state: %v", cur)
			}
			cur.mu.Lock()
			inherited := cur.deleteMode != nil || cur.toolLimitStopped || cur.logicalSessionID != s2.ID || cur.logicalSession != s2
			cur.mu.Unlock()
			if inherited {
				t.Fatal("fresh s2 state inherited s1 shell state")
			}
			for _, h := range s2.GetHistory(0) {
				if !strings.Contains(h.Content, "S2-") {
					t.Fatalf("s2 history polluted by s1: %+v", h)
				}
			}
			old := e.sessions.FindByID(s1.ID)
			if old != nil {
				for _, h := range old.GetHistory(0) {
					if strings.Contains(h.Content, "S2-") {
						t.Fatalf("s2 history leaked into s1: %+v", h)
					}
				}
			}
		})
	}

	t.Run("same_session_keeps_delete_mode", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		e.getOrCreateDeleteModeState(qxRoute, p, tfContext{"chat", "", "root"})
		x, side, _, _ := qxPatrol(t, e, a, qxRoute)
		qxEndPatrol(t, x, side, s1, a)
		shell := qxPrimary(e)
		if shell == nil {
			t.Fatal("idle card-state shell missing")
		}
		shell.mu.Lock()
		del := shell.deleteMode
		shell.mu.Unlock()
		if del == nil {
			t.Fatal("card-state shell lost deleteMode")
		}
		tfSend(e, p.tfPlatform, "", "S1-KEEP")
		tfNext(t, a, "S1-KEEP").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		cur := qxPrimary(e)
		if cur == nil {
			t.Fatal("same-session turn lost primary state")
		}
		cur.mu.Lock()
		kept := cur.deleteMode == del
		cur.mu.Unlock()
		if !kept {
			t.Fatal("same-session turn did not retain deleteMode across cold start")
		}
	})
}

// A replacement session that has reserved an idle warm s1 state but has not
// yet entered recycle (OnAccepted blocked) owns a takeover window. While that
// window is open, switching the route back to s1 must neither accept nor queue
// s1 input, and queue accepts must stay 409; after release s2 must recycle and
// run its own message without s1 crossover. When the replacement session goes
// inactive mid-window (switch to s3), its stale takeover claim must be cleared
// and the s1 backend must still be alive.
func TestTakeoverWindowBlocksS1ReentryAndQueueAccept(t *testing.T) {
	t.Run("reentry_and_queue_accept_rejected", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-TURN")
		tfNext(t, a, "S1-TURN").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		warm := qxPrimary(e)
		if warm == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		warm.mu.Lock()
		hasWarm := warm.agentSession != nil && warm.agentSession.Alive() && warm.logicalSessionID == s1.ID && warm.logicalSession == s1
		warm.mu.Unlock()
		if !hasWarm {
			t.Fatal("expected an idle warm live backend owned by s1")
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		accepted := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S2-WARM", Content: "S2-WARM",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { close(accepted); <-release },
			})
		}()
		qxSignal(t, accepted)
		warm.mu.Lock()
		took := warm.takeoverSession == s2
		warm.mu.Unlock()
		if !took {
			t.Fatal("s2 did not reserve the takeover window before recycle")
		}

		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		p.clearSent()
		var s1Accepted atomic.Int32
		done1 := make(chan struct{})
		go func() {
			defer close(done1)
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S1-REENTER", Content: "S1-REENTER",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { s1Accepted.Add(1) },
			})
		}()
		select {
		case <-done1:
		case <-time.After(4 * time.Second):
			t.Fatal("s1 re-entry blocked during s2 takeover window")
		}
		if s1Accepted.Load() != 0 {
			t.Fatal("s1 re-entry accepted during s2 takeover window")
		}
		if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
			t.Fatalf("s1 re-entry replies=%q, want previous-processing", p.getSent())
		}
		if s1.Busy() {
			t.Fatal("rejected s1 re-entry left s1 locked")
		}
		warm.mu.Lock()
		s1Pending := len(warm.pendingMessages)
		warm.mu.Unlock()
		if s1Pending != 0 {
			t.Fatalf("s1 re-entry queued into the takeover state: %d", s1Pending)
		}
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
		if _, code, err := x.accept(queueTurnRequest{ItemID: "q_s1", Project: "test", SessionKey: qxRoute, Prompt: "S1-QUEUE"}); code != http.StatusConflict || err == nil {
			t.Fatalf("queue accept s1 during takeover window = code %d err %v; want 409", code, err)
		}
		if s1.Busy() {
			t.Fatal("rejected queue accept left s1 locked")
		}
		if len(a.started) != 0 {
			t.Fatal("s1 re-entry started a backend during the s2 takeover window")
		}

		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession back to s2: %v", err)
		}
		releaseFn()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("s2 message did not return after takeover release")
		}
		turn := tfNext(t, a, "S2-WARM")
		turn.s.finish("S2-DONE")
		qxUntil(t, func() bool { return !s2.Busy() && !s1.Busy() })
		warm.mu.Lock()
		stale := warm.takeoverSession
		warm.mu.Unlock()
		if stale != nil {
			t.Fatalf("takeoverSession not cleared after s2 recycle: %v", stale)
		}
		if len(s2.GetHistory(0)) == 0 {
			t.Fatal("s2 turn did not record history")
		}
		for _, h := range s2.GetHistory(0) {
			if strings.Contains(h.Content, "S1-TURN") || strings.Contains(h.Content, "S1-REENTER") || strings.Contains(h.Content, "S1-QUEUE") {
				t.Fatalf("s1 input leaked into s2 history: %+v", h)
			}
		}
	})

	t.Run("busy_s1_rejected_instead_of_queueing", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-TURN")
		tfNext(t, a, "S1-TURN").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		warm := qxPrimary(e)
		if warm == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		warm.mu.Lock()
		hasWarm := warm.agentSession != nil && warm.agentSession.Alive() && warm.logicalSessionID == s1.ID
		warm.mu.Unlock()
		if !hasWarm {
			t.Fatal("expected an idle warm live backend owned by s1")
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		accepted := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S2-WARM", Content: "S2-WARM",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { close(accepted); <-release },
			})
		}()
		qxSignal(t, accepted)
		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		if !s1.TryLock() {
			t.Fatal("failed to simulate an in-flight s1 owner")
		}
		p.clearSent()
		var s1Accepted atomic.Int32
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "S1-BUSY", Content: "S1-BUSY",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
			OnAccepted: func() { s1Accepted.Add(1) },
		})
		sawPrev := tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing))
		warm.mu.Lock()
		pending := len(warm.pendingMessages)
		warm.mu.Unlock()
		s1.UnlockWithoutUpdate()
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession back to s2: %v", err)
		}
		releaseFn()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("s2 message did not return after takeover release")
		}
		if s1Accepted.Load() != 0 {
			t.Fatal("busy s1 message accepted during the s2 takeover window")
		}
		if !sawPrev {
			t.Fatalf("busy s1 replies=%q, want previous-processing", p.getSent())
		}
		if pending != 0 {
			t.Fatalf("busy s1 message queued into the takeover state: %d", pending)
		}
		turn := tfNext(t, a, "S2-WARM")
		turn.s.finish("S2-DONE")
		qxUntil(t, func() bool { return !s2.Busy() })
		for _, h := range s2.GetHistory(0) {
			if strings.Contains(h.Content, "S1-BUSY") {
				t.Fatalf("rejected s1 message leaked into s2 turn: %+v", h)
			}
		}
	})

	t.Run("inactive_replacement_clears_claim_and_keeps_s1", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-TURN")
		tfNext(t, a, "S1-TURN").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		warm := qxPrimary(e)
		if warm == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		warm.mu.Lock()
		orig := warm.agentSession
		hasWarm := orig != nil && orig.Alive() && warm.logicalSessionID == s1.ID
		warm.mu.Unlock()
		if !hasWarm {
			t.Fatal("expected an idle warm live backend owned by s1")
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		accepted := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S2-WARM", Content: "S2-WARM",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { close(accepted); <-release },
			})
		}()
		qxSignal(t, accepted)
		s3 := e.sessions.NewSession(qxRoute, "third")
		if _, err := e.sessions.SwitchSession(qxRoute, s3.ID); err != nil {
			t.Fatalf("SwitchSession s3: %v", err)
		}
		releaseFn()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("inactive s2 message did not return")
		}
		qxUntil(t, func() bool {
			warm.mu.Lock()
			defer warm.mu.Unlock()
			return !s2.Busy() && warm.takeoverSession == nil
		})
		if qxPrimary(e) != warm {
			t.Fatal("inactive s2 replacement removed the s1 warm state")
		}
		warm.mu.Lock()
		alive := !warm.stopped && warm.agentSession == orig && orig.Alive()
		warm.mu.Unlock()
		if !alive {
			t.Fatal("inactive s2 replacement stopped or killed the s1 warm backend")
		}
		if len(a.started) != 0 {
			t.Fatal("inactive s2 replacement started a backend")
		}
		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		tfSend(e, p.tfPlatform, "", "S1-AFTER")
		tfNext(t, a, "S1-AFTER").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		sawAfter := false
		for _, h := range s1.GetHistory(0) {
			if strings.Contains(h.Content, "S1-AFTER") {
				sawAfter = true
			}
		}
		if !sawAfter {
			t.Fatal("s1 did not run after the inactive takeover claim was cleared")
		}
	})
}

// A late orphan detach for s1 during the s2 takeover window (direct call or
// via drainOrphanedQueue on a stale s1 reservation) must not fence/kill the
// shared warm state; s2's message must still complete after release.
func TestTakeoverWindowBlocksLateS1OrphanDetach(t *testing.T) {
	setup := func(t *testing.T) (*Engine, *tqPlatform, *tfAgent, *Session, *Session, *interactiveState, func(), chan struct{}) {
		t.Helper()
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-TURN")
		tfNext(t, a, "S1-TURN").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		warm := qxPrimary(e)
		if warm == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		warm.mu.Lock()
		hasWarm := warm.agentSession != nil && warm.agentSession.Alive() && warm.logicalSessionID == s1.ID
		warm.mu.Unlock()
		if !hasWarm {
			t.Fatal("expected an idle warm live backend owned by s1")
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		accepted := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S2-WARM", Content: "S2-WARM",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { close(accepted); <-release },
			})
		}()
		qxSignal(t, accepted)
		warm.mu.Lock()
		took := warm.takeoverSession == s2
		warm.mu.Unlock()
		if !took {
			t.Fatal("s2 did not reserve the takeover window before recycle")
		}
		return e, p, a, s1, s2, warm, releaseFn, done
	}
	assertS2Runs := func(t *testing.T, e *Engine, a *tfAgent, s1, s2 *Session, warm *interactiveState, releaseFn func(), done chan struct{}) {
		t.Helper()
		releaseFn()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("s2 message did not return after takeover release")
		}
		turn := tfNext(t, a, "S2-WARM")
		turn.s.finish("S2-DONE")
		qxUntil(t, func() bool { return !s2.Busy() })
		saw := false
		for _, h := range s2.GetHistory(0) {
			if strings.Contains(h.Content, "S1-TURN") {
				t.Fatalf("s1 input leaked into s2 history: %+v", h)
			}
			if strings.Contains(h.Content, "S2-WARM") {
				saw = true
			}
		}
		if !saw {
			t.Fatal("s2 takeover message was lost")
		}
		_ = e
		_ = s1
		_ = warm
	}

	t.Run("direct_detach_ignored", func(t *testing.T) {
		e, _, a, s1, s2, warm, releaseFn, done := setup(t)
		e.interactiveMu.Lock()
		orphan := e.detachOrphanedReservationLocked(qxRoute, s1.ID, nil)
		e.interactiveMu.Unlock()
		if orphan != nil {
			t.Fatalf("late s1 orphan detach fenced the takeover state: %v", orphan)
		}
		if qxPrimary(e) != warm {
			t.Fatal("late s1 orphan detach removed the takeover state")
		}
		warm.mu.Lock()
		intact := !warm.stopped && warm.agentSession != nil && warm.agentSession.Alive() && warm.takeoverSession == s2
		warm.mu.Unlock()
		if !intact {
			t.Fatal("late s1 orphan detach stopped or killed the warm s2 takeover")
		}
		assertS2Runs(t, e, a, s1, s2, warm, releaseFn, done)
	})

	t.Run("drain_orphan_ignored", func(t *testing.T) {
		e, _, a, s1, s2, warm, releaseFn, done := setup(t)
		if !s1.TryLock() {
			t.Fatal("failed to simulate a stale locked s1 reservation")
		}
		go e.drainOrphanedQueue(s1, e.sessions, qxRoute, e.agent, "")
		qxUntil(t, func() bool { return !s1.Busy() })
		if qxPrimary(e) != warm {
			t.Fatal("late s1 drain detached the takeover state")
		}
		warm.mu.Lock()
		intact := !warm.stopped && warm.agentSession != nil && warm.agentSession.Alive() && warm.takeoverSession == s2
		warm.mu.Unlock()
		if !intact {
			t.Fatal("late s1 drain stopped or killed the warm s2 takeover")
		}
		assertS2Runs(t, e, a, s1, s2, warm, releaseFn, done)
	})
}

// In-flight lifecycle operations and an unbound rotation shell must survive a
// cross-session message: a deleting card shell owned by s1 must reject s2
// without being swept, and dispatchReservedRotation must bind an unbound cold
// card shell to s1 so a later s2 message cannot steal the bind.
func TestDeletingCardAndUnboundRotationNotClobberedCrossSession(t *testing.T) {
	t.Run("deleting_card_shell_not_clobbered", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		e.getOrCreateDeleteModeState(qxRoute, p, tfContext{"chat", "", "root"})
		x, side, _, _ := qxPatrol(t, e, a, qxRoute)
		qxEndPatrol(t, x, side, s1, a)
		if s1.Busy() {
			t.Fatal("s1 still busy after card shell patrol")
		}
		st := qxPrimary(e)
		if st == nil {
			t.Fatal("card shell state missing")
		}
		st.mu.Lock()
		if st.deleteMode == nil || st.agentSession != nil || st.logicalSessionID != s1.ID {
			st.mu.Unlock()
			t.Fatal("expected an idle card shell owned by s1")
		}
		st.deleteMode.phase = "deleting"
		dm := st.deleteMode
		st.mu.Unlock()
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		p.clearSent()
		var accepted atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.ReceiveMessage(p.tfPlatform, &Message{
				Platform: "test", SessionKey: qxRoute, MessageID: "S2-DEL", Content: "S2-DEL",
				UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
				OnAccepted: func() { accepted.Add(1) },
			})
		}()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("s2 message blocked during card delete")
		}
		if accepted.Load() != 0 {
			t.Fatal("s2 message accepted while s1 card delete is in flight")
		}
		if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
			t.Fatalf("s2 replies=%q, want previous-processing", p.getSent())
		}
		if s2.Busy() {
			t.Fatal("rejected s2 message left s2 locked")
		}
		cur := qxPrimary(e)
		if cur != st {
			t.Fatal("cross-session message replaced the deleting card shell")
		}
		st.mu.Lock()
		kept := !st.stopped && st.deleteMode == dm && st.deleteMode != nil && st.deleteMode.phase == "deleting" && st.logicalSessionID == s1.ID
		st.mu.Unlock()
		if !kept {
			t.Fatal("cross-session message clobbered the deleting card state")
		}
		if len(a.started) != 0 {
			t.Fatal("s2 started a backend during the deleting card")
		}
	})

	t.Run("unbound_rotation_shell_bound_before_s2", func(t *testing.T) {
		e, p, _ := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		e.getOrCreateDeleteModeState(qxRoute, p, tfContext{"chat", "", "root"})
		st := qxPrimary(e)
		if st == nil {
			t.Fatal("unbound cold card shell missing")
		}
		st.mu.Lock()
		unbound := st.logicalSessionID == "" && st.logicalSession == nil && st.deleteMode != nil
		st.mu.Unlock()
		if !unbound {
			t.Fatal("expected an unbound cold card shell")
		}
		op, err := e.sessions.PrepareRotation(qxRoute, s1.ID, "req-r19", "", "HANDOFF")
		if err != nil {
			t.Fatalf("PrepareRotation: %v", err)
		}
		if !s1.TryLock() {
			t.Fatal("failed to lock s1 for the rotation reservation")
		}
		e.sessionSpawnMu.Lock()
		spawnHeld := true
		defer func() {
			if spawnHeld {
				e.sessionSpawnMu.Unlock()
			}
		}()
		errCh := make(chan error, 1)
		go func() {
			_, derr := e.dispatchReservedRotation(s1, e.sessions, qxRoute, qxRoute, op, sendTarget{platform: p, replyCtx: tfContext{"chat", "", "root"}})
			errCh <- derr
		}()
		qxUntil(t, func() bool {
			st.mu.Lock()
			defer st.mu.Unlock()
			return st.rotationFinalizing && st.logicalSessionID == s1.ID && st.logicalSession == s1
		})
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		p.clearSent()
		var accepted atomic.Int32
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "S2-ROT", Content: "S2-ROT",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
			OnAccepted: func() { accepted.Add(1) },
		})
		sawPrev := tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing))
		st.mu.Lock()
		bound := st.logicalSessionID == s1.ID && st.logicalSession == s1 && st.deleteMode != nil
		boundID := st.logicalSessionID
		st.mu.Unlock()
		s2Busy := s2.Busy()

		e.sessionSpawnMu.Unlock()
		spawnHeld = false
		select {
		case derr := <-errCh:
			if derr != nil && !errors.Is(derr, ErrRotationStale) {
				t.Fatalf("dispatchReservedRotation: %v", derr)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("dispatchReservedRotation did not finish after release")
		}
		qxUntil(t, func() bool { return !s1.Busy() })
		if accepted.Load() != 0 {
			t.Fatal("s2 message accepted while the unbound rotation shell was finalizing")
		}
		if !sawPrev {
			t.Fatalf("s2 replies=%q, want previous-processing", p.getSent())
		}
		if s2Busy {
			t.Fatal("rejected s2 message left s2 locked")
		}
		if !bound {
			t.Fatalf("s2 stole the unbound rotation bind: logicalSessionID=%q", boundID)
		}
	})
}

// After a completed turn leaves s1 idle with either a live warm backend or a
// dead backend, a center queue accept on the replacement session s2 (via
// SwitchSession or DeleteByID, with NewSession false or true) must return 202
// and execute cleanly, closing the old backend with no s1 history crossover.
// A still-busy s1 owner and a synthetic foreign primary must still return 409.
func TestIdleHotAndDeadBackendCrossSessionQueueAccept(t *testing.T) {
	cases := []struct {
		name       string
		dead       bool
		deleteByID bool
		newSession bool
	}{
		{"live_switch_primary", false, false, false},
		{"live_delete_new_session", false, true, true},
		{"dead_switch_primary", true, false, false},
		{"dead_delete_new_session", true, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			s1 := e.sessions.GetOrCreateActive(qxRoute)
			tfSend(e, p.tfPlatform, "", "S1-WARM")
			turn := tfNext(t, a, "S1-WARM")
			turn.s.finish("S1-DONE")
			qxUntil(t, func() bool { return !s1.Busy() })
			st := qxPrimary(e)
			if st == nil {
				t.Fatal("no primary state after s1 idle turn")
			}
			st.mu.Lock()
			old := st.agentSession
			hasBackend := old != nil && old.Alive() && st.logicalSessionID == s1.ID && st.logicalSession == s1
			st.mu.Unlock()
			if !hasBackend {
				t.Fatal("expected an idle warm backend owned by s1")
			}
			if tc.dead {
				if err := old.Close(); err != nil {
					t.Fatalf("close old backend: %v", err)
				}
				qxUntil(t, func() bool { return !old.Alive() })
			}
			var s2 *Session
			if tc.deleteByID {
				if !e.sessions.DeleteByID(s1.ID) {
					t.Fatal("DeleteByID failed")
				}
				s2 = e.sessions.GetOrCreateActive(qxRoute)
			} else {
				s2 = e.sessions.NewSession(qxRoute, "switched")
				if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
					t.Fatalf("SwitchSession s2: %v", err)
				}
			}
			if s2.ID == s1.ID {
				t.Fatalf("replacement session reused id %q", s1.ID)
			}
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
			req := queueTurnRequest{ItemID: "q_s2", Project: "test", SessionKey: qxRoute, Prompt: "S2-QUEUE"}
			if tc.newSession {
				req.NewSession = true
			}
			if _, code, err := x.accept(req); err != nil || code != http.StatusAccepted {
				t.Fatalf("accept cross-session idle/dead backend: code=%d err=%v (409 regression)", code, err)
			}
			turn2 := tfNext(t, a, "S2-QUEUE")
			turn2.s.finish("S2-DONE")
			qxUntil(t, func() bool { return !s2.Busy() })
			qxWaitReported(t, x)
			qxUntil(t, func() bool { return !old.Alive() })
			if !tc.newSession {
				hist := s2.GetHistory(0)
				if len(hist) == 0 {
					t.Fatal("s2 turn did not record history")
				}
				sawQueue := false
				for _, h := range hist {
					if strings.Contains(h.Content, "S1-") {
						t.Fatalf("s1 history crossed into s2: %+v", h)
					}
					if strings.Contains(h.Content, "S2-QUEUE") {
						sawQueue = true
					}
				}
				if !sawQueue {
					t.Fatalf("s2 history missing queued prompt: %+v", hist)
				}
			}
			e.sessions.mu.RLock()
			histories := make(map[string][]HistoryEntry)
			for id, s := range e.sessions.sessions {
				histories[id] = s.GetHistory(0)
			}
			e.sessions.mu.RUnlock()
			for _, h := range histories[s2.ID] {
				if strings.Contains(h.Content, "S1-") {
					t.Fatalf("s1 history crossed into s2: %+v", h)
				}
			}
			for id, hist := range histories {
				if id == s1.ID {
					continue
				}
				for _, h := range hist {
					if strings.Contains(h.Content, "S1-WARM") || strings.Contains(h.Content, "S1-DONE") {
						t.Fatalf("s1 history crossed into %s: %+v", id, h)
					}
				}
			}
			if oldHist, ok := histories[s1.ID]; ok {
				for _, h := range oldHist {
					if strings.Contains(h.Content, "S2-QUEUE") || strings.Contains(h.Content, "S2-DONE") {
						t.Fatalf("s2 history crossed into s1: %+v", h)
					}
				}
			}
		})
	}

	t.Run("still_busy_s1_409", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-HOT")
		turn := tfNext(t, a, "S1-HOT")
		qxUntil(t, func() bool { return s1.Busy() })
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
		if _, code, err := x.accept(queueTurnRequest{ItemID: "q_busy", Project: "test", SessionKey: qxRoute, Prompt: "S2-Q"}); code != http.StatusConflict || err == nil {
			t.Fatalf("accept with still-busy s1 = code %d err %v; want 409", code, err)
		}
		if s2.Busy() {
			t.Fatal("rejected accept left s2 locked")
		}
		if len(a.started) != 0 {
			t.Fatal("still-busy s1 accept started a backend")
		}
		turn.s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
	})

	t.Run("synthetic_foreign_409", func(t *testing.T) {
		e, p, a := qxEnv(t)
		_ = e.sessions.GetOrCreateActive(qxRoute)
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		st := &interactiveState{platform: p, replyCtx: tfContext{"chat", "", "root"}, logicalSessionID: "foreign"}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
		if _, code, err := x.accept(queueTurnRequest{ItemID: "q_foreign", Project: "test", SessionKey: qxRoute, Prompt: "S2-Q"}); code != http.StatusConflict || err == nil {
			t.Fatalf("accept with synthetic foreign primary = code %d err %v; want 409", code, err)
		}
		if s2.Busy() {
			t.Fatal("rejected accept left s2 locked")
		}
		if qxPrimary(e) != st || len(a.started) != 0 {
			t.Fatal("rejected synthetic foreign accept mutated primary")
		}
	})
}

// ---- R20 regression coverage ----

func qxWarmIdle(t *testing.T, e *Engine, p *tqPlatform, a *tfAgent) (*Session, *interactiveState) {
	t.Helper()
	s1 := e.sessions.GetOrCreateActive(qxRoute)
	tfSend(e, p.tfPlatform, "", "S1-WARM")
	tfNext(t, a, "S1-WARM").s.finish("S1-DONE")
	qxUntil(t, func() bool { return !s1.Busy() })
	st := qxPrimary(e)
	if st == nil {
		t.Fatal("no warm primary state after s1 idle turn")
	}
	st.mu.Lock()
	ok := st.agentSession != nil && st.agentSession.Alive() && st.logicalSessionID == s1.ID && st.logicalSession == s1
	st.mu.Unlock()
	if !ok {
		t.Fatal("expected an idle warm live backend owned by s1")
	}
	return s1, st
}

func qxTakeoverWindow(t *testing.T, e *Engine, p *tqPlatform, warm *interactiveState, s2 *Session, msgID string) (func(), chan struct{}) {
	t.Helper()
	accepted := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	releaseFn := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: msgID, Content: msgID,
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
			OnAccepted: func() { close(accepted); <-release },
		})
	}()
	qxSignal(t, accepted)
	warm.mu.Lock()
	took := warm.takeoverSession == s2
	warm.mu.Unlock()
	if !took {
		t.Fatal("s2 did not reserve the takeover window before recycle")
	}
	return releaseFn, done
}

func qxWaitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		t.Fatal(what)
	}
}

// In-flight lifecycle operations (unbound modelSwitch and unbound/same-session
// deleteMode deleting) must reject normal chat messages before OnAccepted,
// without queueing them, and leave the card/state intact.
func TestLifecycleOpsRejectNormalMessage(t *testing.T) {
	assertRejected := func(t *testing.T, e *Engine, p *tqPlatform, a *tfAgent, s1 *Session, st *interactiveState, check func()) {
		t.Helper()
		p.clearSent()
		var accepted atomic.Int32
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "MSG", Content: "MSG",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
			OnAccepted: func() { accepted.Add(1) },
		})
		if accepted.Load() != 0 {
			t.Fatal("message accepted during in-flight lifecycle operation")
		}
		if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
			t.Fatalf("replies=%q, want previous-processing", p.getSent())
		}
		if s1.Busy() {
			t.Fatal("rejected message left s1 locked")
		}
		if qxPrimary(e) != st {
			t.Fatal("in-flight lifecycle state was replaced")
		}
		if len(a.started) != 0 {
			t.Fatal("message started a backend during in-flight lifecycle operation")
		}
		st.mu.Lock()
		stopped := st.stopped
		pending := len(st.pendingMessages)
		st.mu.Unlock()
		if stopped {
			t.Fatal("in-flight lifecycle state was stopped")
		}
		if pending != 0 {
			t.Fatalf("message queued during in-flight lifecycle operation: %d", pending)
		}
		check()
	}

	t.Run("unbound_model_switch", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		rc := tfContext{"chat", "", "root"}
		st := &interactiveState{platform: p, replyCtx: rc, eventsNeedResync: true}
		st.modelSwitch = &modelSwitchState{phase: "switching", target: "model-x"}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()
		assertRejected(t, e, p, a, s1, st, func() {
			st.mu.Lock()
			defer st.mu.Unlock()
			if st.logicalSessionID != "" || st.modelSwitch == nil || st.modelSwitch.phase != "switching" {
				t.Fatal("unbound modelSwitch state was mutated")
			}
		})
	})

	t.Run("unbound_delete_deleting", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		dm := e.getOrCreateDeleteModeState(qxRoute, p, tfContext{"chat", "", "root"})
		st := qxPrimary(e)
		if st == nil {
			t.Fatal("delete mode state missing")
		}
		st.mu.Lock()
		if st.logicalSessionID != "" {
			st.mu.Unlock()
			t.Fatal("expected an unbound delete mode state")
		}
		dm.phase = "deleting"
		st.mu.Unlock()
		assertRejected(t, e, p, a, s1, st, func() {
			st.mu.Lock()
			defer st.mu.Unlock()
			if st.deleteMode != dm || st.deleteMode == nil || st.deleteMode.phase != "deleting" || st.logicalSessionID != "" {
				t.Fatal("unbound deleting card state was mutated")
			}
		})
	})

	t.Run("same_session_delete_deleting", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		dm := e.getOrCreateDeleteModeState(qxRoute, p, tfContext{"chat", "", "root"})
		st := qxPrimary(e)
		if st == nil {
			t.Fatal("delete mode state missing")
		}
		st.mu.Lock()
		st.setLogicalSessionLocked(s1)
		dm.phase = "deleting"
		st.mu.Unlock()
		assertRejected(t, e, p, a, s1, st, func() {
			st.mu.Lock()
			defer st.mu.Unlock()
			if st.deleteMode != dm || st.deleteMode == nil || st.deleteMode.phase != "deleting" || st.logicalSessionID != s1.ID {
				t.Fatal("same-session deleting card state was mutated")
			}
		})
	})
}

// During an idle warm takeover window, rotation and manual compress must
// refuse before locking s1 or touching the backend; a queued SCHEDULED
// rotation that hits dispatch under takeover must finalize FAILED with no
// re-dispatch spin.
func TestRotationAndCompressRejectedDuringTakeover(t *testing.T) {
	t.Run("schedule_rotation_takeover_no_spin", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1, warm := qxWarmIdle(t, e, p, a)
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		release, done := qxTakeoverWindow(t, e, p, warm, s2, "S2-ROT")
		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		op, err := e.ScheduleRotation(RotateRequest{
			SessionKey: qxRoute, ExpectedSessionID: s1.ID, RequestID: "r20-sched", Handoff: "TAKEOVER_HANDOFF",
		})
		if !errors.Is(err, ErrRotationStale) {
			t.Fatalf("ScheduleRotation = %+v, err %v; want ErrRotationStale", op, err)
		}
		if s1.Busy() {
			t.Fatal("ScheduleRotation locked s1 during the s2 takeover window")
		}
		if route := e.sessions.KeyForSession(s1.ID); route != "" {
			if _, pending := e.sessions.PendingRotation(route, s1.ID); pending {
				t.Fatal("rotation was queued during the s2 takeover window")
			}
		}
		if r, rerr := e.sessions.Rotation("r20-sched"); rerr == nil && r.Status == "SCHEDULED" {
			t.Fatalf("rotation recorded SCHEDULED during takeover: %+v", r)
		}
		if !e.rotationMu.TryLock() {
			t.Fatal("rotationMu left locked after ErrRotationStale")
		}
		e.rotationMu.Unlock()
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession back to s2: %v", err)
		}
		release()
		qxWaitDone(t, done, "s2 message did not return after takeover release")
		turn := tfNext(t, a, "S2-ROT")
		turn.s.finish("S2-DONE")
		qxUntil(t, func() bool { return !s2.Busy() })
		warm.mu.Lock()
		leftover := warm.takeoverSession
		warm.mu.Unlock()
		if leftover != nil {
			t.Fatalf("takeoverSession not cleared after s2 completed: %v", leftover)
		}
		saw := false
		for _, h := range s2.GetHistory(0) {
			if strings.Contains(h.Content, "S2-ROT") {
				saw = true
			}
		}
		if !saw {
			t.Fatal("s2 turn did not record history after rejected rotation")
		}
	})

	t.Run("queued_scheduled_rotation_takeover_failed", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1, warm := qxWarmIdle(t, e, p, a)
		op, err := e.sessions.PrepareRotation(qxRoute, s1.ID, "r20-queued", "", "QUEUED_HANDOFF")
		if err != nil || op.Status != "SCHEDULED" {
			t.Fatalf("PrepareRotation = %+v, err %v", op, err)
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		release, done := qxTakeoverWindow(t, e, p, warm, s2, "S2-QROT")
		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		if !s1.TryLock() {
			t.Fatal("failed to lock s1 for the queued rotation reservation")
		}
		target := sendTarget{platform: p, replyCtx: tfContext{"chat", "", "root"}}
		rotOp, derr := e.dispatchReservedRotation(s1, e.sessions, qxRoute, qxRoute, op, target)
		if !errors.Is(derr, ErrRotationStale) {
			t.Fatalf("dispatchReservedRotation = %+v, err %v; want ErrRotationStale", rotOp, derr)
		}
		if s1.Busy() {
			t.Fatal("dispatchReservedRotation left s1 locked under takeover")
		}
		final, rerr := e.sessions.Rotation("r20-queued")
		if rerr != nil || final.Status != "FAILED" {
			t.Fatalf("queued rotation status=%q err=%v; want FAILED", final.Status, rerr)
		}
		if !strings.Contains(final.Error, "session takeover in progress") {
			t.Fatalf("queued rotation error=%q; want takeover reason", final.Error)
		}
		if route := e.sessions.KeyForSession(s1.ID); route != "" {
			if _, pending := e.sessions.PendingRotation(route, s1.ID); pending {
				t.Fatal("queued rotation still pending after takeover failure")
			}
		}
		if !e.rotationMu.TryLock() {
			t.Fatal("rotationMu left locked after queued rotation failure")
		}
		e.rotationMu.Unlock()
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession back to s2: %v", err)
		}
		release()
		qxWaitDone(t, done, "s2 message did not return after queued rotation failure")
		turn := tfNext(t, a, "S2-QROT")
		turn.s.finish("S2-DONE")
		qxUntil(t, func() bool { return !s2.Busy() })
		warm.mu.Lock()
		leftover := warm.takeoverSession
		warm.mu.Unlock()
		if leftover != nil {
			t.Fatalf("takeoverSession not cleared after s2 completed: %v", leftover)
		}
	})

	t.Run("cmd_compress_takeover_rejected", func(t *testing.T) {
		p := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
		ta := &tfAgent{started: make(chan tfStart, 32)}
		e := NewEngine("test", &qxCompressorAgent{tfAgent: ta}, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
		e.dataDir = t.TempDir()
		t.Cleanup(func() { _ = e.Stop() })
		s1, warm := qxWarmIdle(t, e, p, ta)
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		release, done := qxTakeoverWindow(t, e, p, warm, s2, "S2-CMP")
		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		p.clearSent()
		e.cmdCompress(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, Content: "/compact",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
		})
		if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
			t.Fatalf("cmdCompress replies=%q, want previous-processing", p.getSent())
		}
		if s1.Busy() {
			t.Fatal("rejected cmdCompress left s1 locked")
		}
		select {
		case s := <-ta.started:
			t.Fatalf("cmdCompress sent %q to the backend during takeover", s.prompt)
		default:
		}
		warm.mu.Lock()
		intact := !warm.stopped && warm.takeoverSession == s2 && warm.agentSession != nil && warm.agentSession.Alive()
		warm.mu.Unlock()
		if !intact {
			t.Fatal("cmdCompress mutated or stopped the takeover state")
		}
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession back to s2: %v", err)
		}
		release()
		qxWaitDone(t, done, "s2 message did not return after rejected compress")
		turn := tfNext(t, ta, "S2-CMP")
		turn.s.finish("S2-DONE")
		qxUntil(t, func() bool { return !s2.Busy() })
		warm.mu.Lock()
		leftover := warm.takeoverSession
		warm.mu.Unlock()
		if leftover != nil {
			t.Fatalf("takeoverSession not cleared after s2 completed: %v", leftover)
		}
	})
}

type qxCompressorAgent struct {
	*tfAgent
}

func (a *qxCompressorAgent) CompressCommand() string { return "/compact" }

// Idle close scheduling and cleanup must never arm or fire while the logical
// session is busy or another takeover is active, including after the takeover
// inactive-exit path re-arms the timer.
func TestIdleRearmGuardsDoNotKillActiveTakeoverOrTurn(t *testing.T) {
	t.Run("inactive_exit_rearm_then_s1_busy", func(t *testing.T) {
		e, p, a := qxEnv(t)
		e.SetAgentSessionIdleTimeout(time.Hour)
		s1, warm := qxWarmIdle(t, e, p, a)
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		release, done := qxTakeoverWindow(t, e, p, warm, s2, "S2-EXIT")
		if _, err := e.sessions.SwitchSession(qxRoute, s1.ID); err != nil {
			t.Fatalf("SwitchSession back to s1: %v", err)
		}
		release()
		qxWaitDone(t, done, "s2 message did not return after inactive-exit release")
		var token uint64
		qxUntil(t, func() bool {
			warm.mu.Lock()
			defer warm.mu.Unlock()
			token = warm.agentSessionIdleToken
			return warm.takeoverSession == nil && token != 0
		})
		warm.mu.Lock()
		backend := warm.agentSession
		alive := backend != nil && backend.Alive()
		warm.mu.Unlock()
		if !alive {
			t.Fatal("warm backend died before idle expiry")
		}
		if !s1.TryLock() {
			t.Fatal("s1.TryLock failed")
		}
		defer s1.Unlock()
		// Simulate the re-armed idle timer firing while s1 has started a new turn.
		e.cleanupInteractiveStateForIdleToken(qxRoute, warm, token, time.Hour)
		cur := qxPrimary(e)
		warm.mu.Lock()
		still := !warm.stopped && warm.agentSession == backend && backend.Alive()
		warm.mu.Unlock()
		if cur != warm || !still {
			t.Fatal("idle cleanup killed the live backend while s1 was busy after takeover inactive-exit re-arm")
		}
	})

	t.Run("s3_takeover_cleanup_guard", func(t *testing.T) {
		e, p, a := qxEnv(t)
		e.SetAgentSessionIdleTimeout(time.Hour)
		_, warm := qxWarmIdle(t, e, p, a)
		warm.mu.Lock()
		token := warm.agentSessionIdleToken
		backend := warm.agentSession
		warm.mu.Unlock()
		if token == 0 || backend == nil {
			t.Fatal("warm idle timer was not armed")
		}
		s3 := e.sessions.NewSession(qxRoute, "s3")
		if !s3.TryLock() {
			t.Fatal("s3.TryLock failed")
		}
		defer s3.Unlock()
		warm.mu.Lock()
		warm.takeoverSession = s3
		warm.mu.Unlock()
		e.cleanupInteractiveStateForIdleToken(qxRoute, warm, token, time.Hour)
		cur := qxPrimary(e)
		warm.mu.Lock()
		still := !warm.stopped && warm.agentSession == backend && backend.Alive() && warm.takeoverSession == s3
		warm.mu.Unlock()
		if cur != warm || !still {
			t.Fatal("idle cleanup killed the backend while s3 takeover was active")
		}
	})

	t.Run("schedule_guards_busy_and_takeover", func(t *testing.T) {
		e, p, a := qxEnv(t)
		e.SetAgentSessionIdleTimeout(time.Hour)
		s1, warm := qxWarmIdle(t, e, p, a)
		warm.mu.Lock()
		baseToken := warm.agentSessionIdleToken
		warm.mu.Unlock()
		if baseToken == 0 {
			t.Fatal("warm idle timer was not armed")
		}
		if !s1.TryLock() {
			t.Fatal("s1.TryLock failed")
		}
		e.scheduleAgentSessionIdleClose(qxRoute, warm)
		warm.mu.Lock()
		busyToken, busyCancel := warm.agentSessionIdleToken, warm.agentSessionIdleCancel
		warm.mu.Unlock()
		s1.Unlock()
		if busyToken != 0 || busyCancel != nil {
			t.Fatal("idle timer armed while the logical session was busy")
		}
		s3 := e.sessions.NewSession(qxRoute, "s3")
		if !s3.TryLock() {
			t.Fatal("s3.TryLock failed")
		}
		defer s3.Unlock()
		warm.mu.Lock()
		warm.takeoverSession = s3
		warm.mu.Unlock()
		e.scheduleAgentSessionIdleClose(qxRoute, warm)
		warm.mu.Lock()
		takeToken, takeCancel := warm.agentSessionIdleToken, warm.agentSessionIdleCancel
		warm.mu.Unlock()
		if takeToken != 0 || takeCancel != nil {
			t.Fatal("idle timer armed while an active takeover was present")
		}
	})
}

type qxGateCloseSession struct {
	*tfSession
	closeEntered chan struct{}
	closeRelease chan struct{}
	closeDone    atomic.Bool
	closeOnce    sync.Once
}

func (s *qxGateCloseSession) Close() error {
	s.closeOnce.Do(func() { close(s.closeEntered) })
	<-s.closeRelease
	err := s.tfSession.Close()
	s.closeDone.Store(true)
	return err
}

type qxSlowCloseAgent struct {
	*tfAgent
	gate    *qxGateCloseSession
	mu      sync.Mutex
	starts  int
	startCh chan struct{}
}

func (a *qxSlowCloseAgent) StartSession(context.Context, string) (AgentSession, error) {
	a.mu.Lock()
	a.starts++
	n := a.starts
	a.mu.Unlock()
	if n == 1 {
		return a.gate, nil
	}
	select {
	case a.startCh <- struct{}{}:
	default:
	}
	return &tfSession{id: fmt.Sprint(n), events: make(chan Event, 16), a: a.tfAgent}, nil
}

func qxSlowCloseEnv(t *testing.T) (*Engine, *tqPlatform, *tfAgent, *qxGateCloseSession) {
	t.Helper()
	p := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
	ta := &tfAgent{started: make(chan tfStart, 32)}
	gate := &qxGateCloseSession{
		tfSession:    &tfSession{id: "warm-gate", events: make(chan Event, 16), a: ta},
		closeEntered: make(chan struct{}),
		closeRelease: make(chan struct{}),
	}
	ag := &qxSlowCloseAgent{tfAgent: ta, gate: gate, startCh: make(chan struct{}, 8)}
	e := NewEngine("test", ag, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	t.Cleanup(func() { _ = e.Stop() })
	return e, p, ta, gate
}

// Cross-session new_per_run accept must recycle an idle warm backend
// synchronously before NewSideSession (issue #327), install a fresh
// placeholder behind a stop fence, and drain late s2 messages afterwards.
// A slow unsolicited reader must not block accept while it holds x.mu.
func TestCrossSessionQueueNewSessionRecyclesBeforeSide(t *testing.T) {
	t.Run("slow_close_before_new_side_and_late_message", func(t *testing.T) {
		e, p, ta, gate := qxSlowCloseEnv(t)
		var releaseOnce sync.Once
		releaseClose := func() { releaseOnce.Do(func() { close(gate.closeRelease) }) }
		t.Cleanup(releaseClose)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-WARM")
		tfNext(t, ta, "S1-WARM").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		warm := qxPrimary(e)
		if warm == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		warm.mu.Lock()
		hasWarm := warm.agentSession == gate && gate.Alive() && warm.logicalSessionID == s1.ID
		warm.mu.Unlock()
		if !hasWarm {
			t.Fatal("expected the gated warm backend to belong to s1")
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		countSessions := func() int {
			e.sessions.mu.Lock()
			defer e.sessions.mu.Unlock()
			return len(e.sessions.sessions)
		}
		before := countSessions()
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
		accDone := make(chan struct{})
		var accCode int
		var accErr error
		go func() {
			defer close(accDone)
			_, accCode, accErr = x.accept(queueTurnRequest{
				ItemID: "q_slow", Attempt: "a1", Project: "test", SessionKey: qxRoute, Prompt: "PATROL-SLOW", NewSession: true,
			})
		}()
		qxWaitDone(t, accDone, "accept blocked")
		if accCode != http.StatusAccepted || accErr != nil {
			t.Fatalf("accept = code %d err %v; want 202", accCode, accErr)
		}
		qxSignal(t, gate.closeEntered)
		deadline := time.Now().Add(4 * time.Second)
		for {
			select {
			case s := <-ta.started:
				t.Fatalf("sent %q before old live backend Close completed (issue #327)", s.prompt)
			default:
			}
			buf := make([]byte, 1<<18)
			size := runtime.Stack(buf, true)
			if bytes.Count(buf[:size], []byte("(*Engine).recycleTakeoverForPatrol(")) >= 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("recycle did not block waiting for the old live backend Close")
			}
			runtime.Gosched()
		}
		if got := countSessions(); got != before {
			t.Fatalf("NewSideSession created before old backend Close completed (%d -> %d)", before, got)
		}
		if gate.closeDone.Load() {
			t.Fatal("old backend Close claimed done before release")
		}
		releaseClose()
		sideTurn := tfNext(t, ta, "PATROL-SLOW")
		if !gate.closeDone.Load() {
			t.Fatal("patrol started before old backend Close completed")
		}
		st := qxPrimary(e)
		if st == nil || st == warm {
			t.Fatal("primary placeholder was not replaced after recycle")
		}
		st.mu.Lock()
		placeholderOK := st.placeholder && st.logicalSessionID == s2.ID && st.logicalSession == s2 && st.agentSession == nil
		st.mu.Unlock()
		if !placeholderOK {
			t.Fatal("expected a fresh placeholder owned by s2 after takeover recycle")
		}
		p.clearSent()
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "LATE-S2", Content: "LATE-S2",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
		})
		st.mu.Lock()
		queued := len(st.pendingMessages)
		st.mu.Unlock()
		if queued != 1 {
			t.Fatalf("late s2 message did not queue into the fresh placeholder: %d", queued)
		}
		sideTurn.s.finish("PATROL-DONE")
		lateTurn := tfNext(t, ta, "LATE-S2")
		lateTurn.s.finish("LATE-DONE")
		qxUntil(t, func() bool { return !s2.Busy() })
		qxWaitReported(t, x)
		sawLate := false
		for _, h := range s2.GetHistory(0) {
			if strings.Contains(h.Content, "S1-WARM") || strings.Contains(h.Content, "PATROL-SLOW") {
				t.Fatalf("s1/patrol history leaked into s2: %+v", h)
			}
			if strings.Contains(h.Content, "LATE-S2") {
				sawLate = true
			}
		}
		if !sawLate {
			t.Fatalf("s2 history missing late queued message: %+v", s2.GetHistory(0))
		}
	})

	t.Run("slow_unsolicited_reader_accept_not_blocked", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "S1-WARM")
		warmTurn := tfNext(t, a, "S1-WARM")
		warmTurn.s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		st := qxPrimary(e)
		if st == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		if err := warmTurn.s.Close(); err != nil {
			t.Fatalf("close warm backend: %v", err)
		}
		qxUntil(t, func() bool { return !warmTurn.s.Alive() })
		doneCh := make(chan struct{})
		var doneOnce sync.Once
		closeDone := func() { doneOnce.Do(func() { close(doneCh) }) }
		t.Cleanup(closeDone)
		var cancelCalled atomic.Bool
		st.mu.Lock()
		st.unsolicitedCancel = func() { cancelCalled.Store(true) }
		st.unsolicitedDone = doneCh
		st.pending = nil
		st.mu.Unlock()
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
		type accRes struct {
			code int
			err  error
		}
		resCh := make(chan accRes, 1)
		start := time.Now()
		go func() {
			_, code, err := x.accept(queueTurnRequest{
				ItemID: "q_dead", Attempt: "a1", Project: "test", SessionKey: qxRoute, Prompt: "S2-AFTER-DEAD", NewSession: true,
			})
			resCh <- accRes{code, err}
		}()
		select {
		case res := <-resCh:
			if res.code != http.StatusAccepted || res.err != nil {
				t.Fatalf("accept = code %d err %v; want 202", res.code, res.err)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("accept blocked %v on a slow unsolicited reader while holding x.mu", elapsed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("accept blocked on a slow unsolicited reader while holding x.mu")
		}
		if !x.mu.TryLock() {
			t.Fatal("x.mu left locked after accept")
		}
		x.mu.Unlock()
		if !cancelCalled.Load() {
			t.Fatal("unsolicitedCancel was not signalled non-blockingly")
		}
		cur := qxPrimary(e)
		if cur == nil || cur == st {
			t.Fatal("dead cross-session state was not replaced")
		}
		cur.mu.Lock()
		replaced := cur.placeholder && cur.logicalSessionID == s2.ID && cur.logicalSession == s2 && cur.agentSession == nil
		cur.mu.Unlock()
		if !replaced {
			t.Fatal("expected a clean placeholder owned by s2 after dead backend accept")
		}
		turn := tfNext(t, a, "S2-AFTER-DEAD")
		turn.s.finish("S2-DONE")
		qxWaitReported(t, x)
	})
}

func qxFailEnv(t *testing.T) (*Engine, *failing230002Platform, *tfAgent) {
	t.Helper()
	base := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
	fp := &failing230002Platform{Platform: base}
	a := &tfAgent{started: make(chan tfStart, 32)}
	e := NewEngine("test", a, []Platform{fp}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	t.Cleanup(func() { _ = e.Stop() })
	return e, fp, a
}

// Takeover early exits (visible 230002 fast-fail, FirstInput uncertain and
// topicRun.cancelled) must clear the takeover claim and re-arm the idle timer
// without killing s1's live backend.
func TestTakeoverEarlyExitCleansClaimAndRearmsIdle(t *testing.T) {
	t.Run("visible_230002_fast_fail", func(t *testing.T) {
		e, fp, a := qxFailEnv(t)
		e.SetAgentSessionIdleTimeout(time.Hour)
		s1 := e.sessions.GetOrCreateActive(qxRoute)
		rc := tfContext{"chat", "", "root"}
		e.ReceiveMessage(fp, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "S1-WARM", Content: "S1-WARM",
			UserID: "commander", ReplyCtx: rc,
		})
		tfNext(t, a, "S1-WARM").s.finish("S1-DONE")
		qxUntil(t, func() bool { return !s1.Busy() })
		warm := qxPrimary(e)
		if warm == nil {
			t.Fatal("no warm primary state after s1 idle turn")
		}
		warm.mu.Lock()
		backend := warm.agentSession
		hasWarm := backend != nil && backend.Alive() && warm.logicalSessionID == s1.ID && warm.logicalSession == s1
		warm.mu.Unlock()
		if !hasWarm {
			t.Fatal("expected an idle warm live backend owned by s1")
		}
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		fp.setErr(errors.New("feishu send failed: code=230002 msg=Bot/User can NOT be out of the chat"))
		finished := make(chan queueTurnReport, 4)
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(_ context.Context, _, event string, report queueTurnReport) error {
			if event == "finished" {
				finished <- report
			}
			return nil
		})
		start, code, err := x.accept(queueTurnRequest{
			ItemID: "q_vis", Attempt: "a1", Project: "test", SessionKey: qxRoute, Prompt: "S2-VISIBLE", Visible: true, NewSession: true,
		})
		if err != nil || code != http.StatusAccepted {
			t.Fatalf("accept = code %d err %v; want 202", code, err)
		}
		var report queueTurnReport
		select {
		case report = <-finished:
		case <-time.After(4 * time.Second):
			t.Fatal("no finished report for 230002 fast fail")
		}
		if report.Status != queueReportFailed || report.Reason != queueReasonBotNotInChat {
			t.Fatalf("report=%+v; want failed %s", report, queueReasonBotNotInChat)
		}
		qxUntil(t, func() bool { return !s2.Busy() })
		cur := qxPrimary(e)
		warm.mu.Lock()
		takeover := warm.takeoverSession
		rearmed := warm.agentSessionIdleCancel != nil && warm.agentSessionIdleToken != 0
		alive := warm.agentSession == backend && backend.Alive()
		warm.mu.Unlock()
		if cur != warm {
			t.Fatal("230002 fast fail replaced or dropped the warm s1 state")
		}
		if takeover != nil {
			t.Fatal("takeoverSession not cleared after 230002 fast fail")
		}
		if !alive {
			t.Fatal("230002 fast fail killed the warm s1 backend")
		}
		if !rearmed {
			t.Fatal("idle timer not re-armed after 230002 fast fail")
		}
		if s2.Busy() {
			t.Fatal("s2 still locked after 230002 fast fail")
		}
		if len(a.started) != 0 {
			t.Fatal("230002 fast fail started a new backend")
		}
		_ = start
	})

	t.Run("first_input_uncertain_keeps_s1_backend", func(t *testing.T) {
		e, p, a := qxEnv(t)
		e.SetAgentSessionIdleTimeout(time.Hour)
		s1, warm := qxWarmIdle(t, e, p, a)
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		s2.PendingFirstInput = &FirstInput{State: "in_flight", Text: "handoff prompt"}
		e.sessions.Save()
		accepted := make(chan struct{})
		p.clearSent()
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "S2-UNCERTAIN", Content: "S2-UNCERTAIN",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"},
			OnAccepted: func() { close(accepted) },
		})
		qxSignal(t, accepted)
		qxUntil(t, func() bool {
			warm.mu.Lock()
			defer warm.mu.Unlock()
			return warm.takeoverSession == nil
		})
		qxUntil(t, func() bool { return tfSaw(p.tfPlatform, e.i18n.T(MsgRotationUncertain)) })
		cur := qxPrimary(e)
		warm.mu.Lock()
		intact := !warm.stopped && warm.logicalSessionID == s1.ID && warm.logicalSession == s1 && warm.agentSession != nil && warm.agentSession.Alive()
		rearmed := warm.agentSessionIdleCancel != nil && warm.agentSessionIdleToken != 0
		takeover := warm.takeoverSession
		warm.mu.Unlock()
		if cur != warm {
			t.Fatal("FirstInput uncertain cleanup replaced or killed the s1 takeover state")
		}
		if !intact {
			t.Fatal("FirstInput uncertain killed the s1 live backend")
		}
		if takeover != nil {
			t.Fatal("takeoverSession not cleared on FirstInput uncertain early exit")
		}
		if !rearmed {
			t.Fatal("idle timer not re-armed after FirstInput uncertain early exit")
		}
		if s2.Busy() {
			t.Fatal("s2 locked after FirstInput uncertain early exit")
		}
		if len(a.started) != 0 {
			t.Fatal("FirstInput uncertain early exit started a backend")
		}
	})

	t.Run("topic_run_cancelled_clears_claim", func(t *testing.T) {
		e, p, a := qxEnv(t)
		e.SetAgentSessionIdleTimeout(time.Hour)
		s1, warm := qxWarmIdle(t, e, p, a)
		s2 := e.sessions.NewSession(qxRoute, "switched")
		if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
			t.Fatalf("SwitchSession s2: %v", err)
		}
		run := &topicRun{}
		run.cancelled.Store(true)
		accepted := make(chan struct{})
		e.ReceiveMessage(p.tfPlatform, &Message{
			Platform: "test", SessionKey: qxRoute, MessageID: "S2-TOPIC", Content: "S2-TOPIC",
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}, topicRun: run,
			OnAccepted: func() { close(accepted) },
		})
		qxSignal(t, accepted)
		qxUntil(t, func() bool {
			warm.mu.Lock()
			defer warm.mu.Unlock()
			return warm.takeoverSession == nil
		})
		qxUntil(t, func() bool { return !s2.Busy() })
		cur := qxPrimary(e)
		warm.mu.Lock()
		intact := !warm.stopped && warm.logicalSessionID == s1.ID && warm.agentSession != nil && warm.agentSession.Alive()
		rearmed := warm.agentSessionIdleCancel != nil && warm.agentSessionIdleToken != 0
		warm.mu.Unlock()
		if cur != warm {
			t.Fatal("topicRun.cancelled early exit replaced or killed the s1 takeover state")
		}
		if !intact {
			t.Fatal("topicRun.cancelled early exit killed the s1 live backend")
		}
		if !rearmed {
			t.Fatal("idle timer not re-armed after topicRun.cancelled early exit")
		}
		if len(a.started) != 0 {
			t.Fatal("topicRun.cancelled early exit started a backend")
		}
	})
}

type qxAutonomousSession struct {
	*tfSession
	running atomic.Bool
}

func (s *qxAutonomousSession) GoalTurnRunning() bool { return s.running.Load() }

// A native autonomous turn can run while s1 is not Busy. Cross-session input
// must be rejected and must not steal or kill the autonomous backend.
func TestNativeAutonomousTurnRejectsCrossSessionMessage(t *testing.T) {
	e, p, a := qxEnv(t)
	s1 := e.sessions.GetOrCreateActive(qxRoute)
	backend := &qxAutonomousSession{tfSession: &tfSession{id: "auto-1", events: make(chan Event, 4), a: a}}
	backend.running.Store(true)
	rc := tfContext{"chat", "", "root"}
	st := &interactiveState{agentSession: backend, agent: a, platform: p, replyCtx: rc, stopCh: make(chan struct{})}
	st.setLogicalSessionLocked(s1)
	e.interactiveMu.Lock()
	e.interactiveStates[qxRoute] = st
	e.interactiveMu.Unlock()

	s2 := e.sessions.NewSession(qxRoute, "switched")
	if _, err := e.sessions.SwitchSession(qxRoute, s2.ID); err != nil {
		t.Fatalf("SwitchSession s2: %v", err)
	}
	p.clearSent()
	var accepted atomic.Int32
	e.ReceiveMessage(p.tfPlatform, &Message{
		Platform: "test", SessionKey: qxRoute, MessageID: "S2-AUTO", Content: "S2-AUTO",
		UserID: "commander", ReplyCtx: rc, OnAccepted: func() { accepted.Add(1) },
	})
	if accepted.Load() != 0 {
		t.Fatal("cross-session message accepted during s1 native autonomous turn")
	}
	if !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
		t.Fatalf("replies=%q, want previous-processing", p.getSent())
	}
	if s2.Busy() {
		t.Fatal("rejected cross-session message left s2 locked")
	}
	if s1.Busy() {
		t.Fatal("native autonomous s1 was locked by the rejected message")
	}
	if qxPrimary(e) != st {
		t.Fatal("native autonomous state was replaced")
	}
	st.mu.Lock()
	intact := !st.stopped && st.agentSession == backend && st.takeoverSession == nil && len(st.pendingMessages) == 0
	st.mu.Unlock()
	if !intact || !backend.Alive() {
		t.Fatal("cross-session message killed or stole the s1 autonomous backend")
	}
	if len(a.started) != 0 {
		t.Fatal("rejected message started a backend during a native autonomous turn")
	}
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
	if _, code, err := x.accept(queueTurnRequest{ItemID: "q_auto", Project: "test", SessionKey: qxRoute, Prompt: "S2-QAUTO"}); code != http.StatusConflict || err == nil {
		t.Fatalf("queue accept during native autonomous turn = code %d err %v; want 409", code, err)
	}
	if s2.Busy() {
		t.Fatal("rejected queue accept left s2 locked")
	}
	st.mu.Lock()
	still := !st.stopped && st.agentSession == backend && st.takeoverSession == nil && len(st.pendingMessages) == 0
	st.mu.Unlock()
	if !still || !backend.Alive() {
		t.Fatal("queue accept killed or stole the s1 autonomous backend")
	}
	if len(a.started) != 0 {
		t.Fatal("queue accept started a backend during a native autonomous turn")
	}
}

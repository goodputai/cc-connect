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

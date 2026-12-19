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

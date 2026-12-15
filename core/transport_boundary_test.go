package core

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type transferPlatform struct {
	replyCtxRecordingPlatform
	stop func()
}

func (p *transferPlatform) StartTyping(context.Context, any) func() { return p.stop }
func TestTransportHandoffReplyContext(t *testing.T) {
	for _, failed := range []bool{true, false} {
		t.Run(map[bool]string{true: "failure", false: "reservation"}[failed], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, state, session, wire, _ := wireEngine(t)
				a := &rotationWire{stoppedWire: wire}
				p := &transferPlatform{}
				p.n = "test"
				state.platform = p
				state.agentSession = a
				state.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
				session.SetAgentSessionID(a.CurrentSessionID(), e.agent.Name())
				if !session.TryLock() {
					t.Fatal("session lock")
				}
				state.pendingMessages = []queuedMessage{{platform: p, replyCtx: "Q", content: "pending", goalObjective: true, msgSessionKey: wireKey}}
				first := Event{Type: EventResult, Done: true, Content: "A"}
				if failed {
					first = Event{Type: EventError, Done: true, Error: errors.New("A failed")}
				} else {
					if _, err := e.sessions.PrepareRotation(wireKey, session.ID, "req", "switch", "next"); err != nil {
						t.Fatal(err)
					}
				}
				p.stop = func() { a.completed = 2; close(a.done) }
				a.completed = 1
				a.events <- first
				e.processInteractiveMessageWith(p, &Message{SessionKey: wireKey, MessageID: "A", Content: "go", ReplyCtx: "A", Platform: p.Name()}, session, e.agent, e.sessions, wireKey, "", wireKey)
				// The transport has stopped while the overflow sender still holds B.
				a.events <- Event{Type: EventResult, Done: true, Content: "B-tail"}
				close(a.events)
				synctest.Wait()
				var got, refused int
				for _, ev := range p.recordedEvents() {
					if strings.Contains(ev.content, "B-tail") {
						got++
						if ev.replyCtx != "A" {
							t.Errorf("B delivered to %v", ev.replyCtx)
						}
					} else if ev.replyCtx == "Q" {
						refused++
					}
				}
				if got != 1 || refused != 1 || session.Busy() {
					t.Fatalf("tail=%d refused=%d calls=%v", got, refused, p.recordedEvents())
				}
			})
		})
	}
}

type countWire struct {
	*rotationWire
	sends int
}

func (a *countWire) Send(string, string, []ImageAttachment, []FileAttachment) error {
	a.sends++
	return errors.New("unexpected wake")
}

func TestTransportRotationDeliveredDuringPreparation(t *testing.T) {
	for _, failStart := range []bool{true, false} {
		t.Run(map[bool]string{true: "candidate_failed", false: "seal_refused"}[failStart], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, state, session, wire, p := wireEngine(t)
				a := &countWire{rotationWire: &rotationWire{stoppedWire: wire}}
				session.SetAgentSessionID(a.CurrentSessionID(), e.agent.Name())
				state.agentSession = a
				state.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
				state.agent = &preparingAgent{prepare: func() (AgentSession, error) {
					a.completed = 1
					a.events <- Event{Type: EventResult, Content: "delivered B", Done: true}
					synctest.Wait()
					if failStart {
						return nil, errors.New("start failed")
					}
					return &stubAgentSession{}, nil
				}}
				e.startUnsolicitedReader(state, session, e.sessions, wireKey, "")
				synctest.Wait()
				op, err := e.ScheduleRotation(RotateRequest{SessionKey: wireKey, ExpectedSessionID: session.ID, RequestID: "R", Handoff: "next"})
				synctest.Wait()
				if err == nil || op.Status != "FAILED" || a.sends != 0 || len(state.pendingMessages) != 0 || e.sessions.LookupActive(wireKey) != session || session.Busy() || strings.Count(strings.Join(p.getSent(), ""), "delivered B") != 1 {
					t.Fatalf("op=%s err=%v extra sends=%d pending=%d", op.Status, err, a.sends, len(state.pendingMessages))
				}
			})
		})
	}
}

func TestTransportDeadReservationQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, state, session, wire, p := wireEngine(t)
		calls := 0
		state.agent = &preparingAgent{prepare: func() (AgentSession, error) { calls++; return nil, errors.New("unexpected restart") }}
		if !session.TryLock() {
			t.Fatal("session lock")
		}
		close(wire.done)
		close(wire.events)
		state.pendingMessages = []queuedMessage{{platform: p, replyCtx: "Q", content: "queued", msgSessionKey: wireKey}}
		e.releaseRotationReservation(session, e.sessions, wireKey)
		synctest.Wait()
		if calls != 0 || session.Busy() || len(state.pendingMessages) != 0 || len(p.getSent()) != 1 {
			t.Fatalf("restarts=%d busy=%v results=%v", calls, session.Busy(), p.getSent())
		}
	})
}

type failureNoticeGate struct {
	stubPlatformEngine
	entered, release chan struct{}
	once             sync.Once
}

func (p *failureNoticeGate) Send(ctx context.Context, rc any, text string) error {
	if strings.Contains(text, "native reply delivery") || strings.Contains(text, "turn or final reply delivery") {
		p.once.Do(func() { close(p.entered) })
		<-p.release
	}
	return p.stubPlatformEngine.Send(ctx, rc, text)
}

func TestTransportRotationDuringFailureNotice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, state, session, wire, _ := wireEngine(t)
		a := &rotationWire{stoppedWire: wire}
		p := &failureNoticeGate{entered: make(chan struct{}), release: make(chan struct{})}
		p.n = "test"
		state.platform = p
		state.agentSession = a
		state.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
		state.agent = &preparingAgent{prepare: func() (AgentSession, error) { return &stubAgentSession{}, nil }}
		if _, err := e.sessions.PrepareRotation(wireKey, session.ID, "R1", "switch", "next"); err != nil {
			t.Fatal(err)
		}
		a.completed = 1
		a.events <- Event{Type: EventError, Done: true, Error: errors.New("failed")}
		e.startUnsolicitedReader(state, session, e.sessions, wireKey, "")
		synctest.Wait()
		select {
		case <-p.entered:
		default:
			t.Fatal("missing failure notice")
		}
		go func() {
			_, _ = e.ScheduleRotation(RotateRequest{SessionKey: wireKey, ExpectedSessionID: session.ID, RequestID: "R2", Handoff: "retry"})
		}()
		synctest.Wait()
		close(p.release)
		synctest.Wait()
		op1, _ := e.sessions.Rotation("R1")
		op2, err := e.sessions.Rotation("R2")
		if err != nil || op1.Status != "FAILED" || op2.Status == "SCHEDULED" {
			t.Errorf("old=%s new=%s err=%v", op1.Status, op2.Status, err)
		}
		e.cancel()
		synctest.Wait()
	})
}
func TestTransportRotationReplacementWhileLocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, state, session, wire, _ := wireEngine(t)
		a := &rotationWire{stoppedWire: wire}
		p := &failureNoticeGate{entered: make(chan struct{}), release: make(chan struct{})}
		p.n = "test"
		state.platform = p
		state.agentSession = a
		state.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
		state.agent = &preparingAgent{prepare: func() (AgentSession, error) { return &stubAgentSession{}, nil }}
		if !session.TryLock() {
			t.Fatal("lock")
		}
		if _, err := e.sessions.PrepareRotation(wireKey, session.ID, "R1", "switch", "next"); err != nil {
			t.Fatal(err)
		}
		a.running = true
		state.rotationOutcome = rotationTurnOutcome{Complete: true, Delivered: true}
		e.startUnsolicitedReader(state, session, e.sessions, wireKey, "")
		go e.drainPendingMessages(state, session, e.sessions, wireKey)
		synctest.Wait()
		select {
		case <-p.entered:
		default:
			t.Fatal("missing failure notice")
		}
		a.running = false
		a.completed = 1
		a.events <- Event{Type: EventResult, Content: "done", Done: true}
		synctest.Wait()
		op, err := e.ScheduleRotation(RotateRequest{SessionKey: wireKey, ExpectedSessionID: session.ID, RequestID: "R2", Handoff: "next"})
		if err != nil || op.Status != "SCHEDULED" {
			t.Fatalf("R2 not scheduled: %v %v", op, err)
		}
		close(p.release)
		synctest.Wait()
		op2, err := e.sessions.Rotation("R2")
		if err != nil || op2.Status == "SCHEDULED" {
			t.Errorf("no owner for R2: %+v err=%v", op2, err)
		}
		e.cancel()
		synctest.Wait()
	})
}

type wireUncertain struct{ error }

func (wireUncertain) DeliveryUncertain() bool { return true }
func TestTransportBusyInput(t *testing.T) {
	t.Run("unknown-steer", func(t *testing.T) {
		e, p, a, key := deferredFixture(t, false, true)
		a.injectErr = wireUncertain{errors.New("steer timed out")}
		accepted := 0
		e.ReceiveMessage(p, &Message{SessionKey: key, Content: "once", OnAccepted: func() { accepted++ }})
		if n := a.PendingMidTurnMessages(); n != 0 || accepted != 0 || len(e.sessions.LookupActive(key).GetHistory(1)) != 0 || !strings.Contains(strings.Join(p.getSent(), " "), "timed out") {
			t.Fatalf("ack=%d queued=%d reply=%v", accepted, n, p.getSent())
		}
	})
	for _, cmd := range []string{"/ps", "/btw"} {
		t.Run(cmd, func(t *testing.T) {
			e, p, a, key := goalInjectFixture(t, false, true)
			sendText(e, p, key, cmd+" remind")
			if len(a.injected) != 1 || a.injected[0] != "remind" {
				t.Fatalf("not steered: %v %v", a.injected, p.getSent())
			}
			a.running = false
			e.interactiveStates[key].midTurnReady = false
			p.clearSent()
			sendText(e, p, key, cmd+" late")
			if len(a.injected) != 1 || strings.Contains(strings.Join(p.getSent(), ""), e.i18n.T(MsgPsSent)) {
				t.Fatal("sent before start")
			}
		})
	}
	t.Run("approval", func(t *testing.T) {
		e, s, _, a, p := wireEngine(t)
		a.answer = make(chan struct{})
		a.release = make(chan struct{})
		s.pending = &pendingPermission{nonce: permissionNonce(), platform: p.Name(), route: wireKey, backend: a, Resolved: make(chan struct{})}
		content := "perm:allow:" + s.pending.nonce
		click := &Message{SessionKey: wireKey, IsPermissionResponse: true}
		finished := make(chan bool, 1)
		go func() { finished <- e.handlePendingPermission(p, click, content, wireKey) }()
		<-a.answer
		duplicate := e.handlePendingPermission(p, click, content, wireKey)
		swallowed := e.handlePendingPermission(p, &Message{SessionKey: wireKey, Content: "more"}, "more", wireKey)
		close(a.release)
		if !<-finished || !duplicate || swallowed {
			t.Errorf("duplicate=%v ordinary swallowed=%v", duplicate, swallowed)
		}
	})
	t.Run("goal-backlog", func(t *testing.T) {
		e, p, a, key := deferredFixture(t, false, true)
		a.running = false
		a.info = GoalInfo{}
		a.queued = []DeferredMessage{{Files: []FileAttachment{{FileName: "first"}}, Notify: func(string, error) {}}}
		sendText(e, p, key, "/goal second")
		state := e.interactiveStates[key]
		if n := len(state.pendingMessages); n != 0 || a.PendingMidTurnMessages() != 1 || len(p.getSent()) != 1 || !strings.Contains(p.getSent()[0], "goal") {
			t.Fatalf("goal queued over attachment: n=%d reply=%v", n, p.getSent())
		}
	})
}

type rotationWire struct {
	*stoppedWire
	completed uint64
	running   bool
}

func (a *rotationWire) NativeTurnProgress() (uint64, bool) { return a.completed, a.running }
func (a *rotationWire) GoalTurnRunning() bool              { return a.running }
func (a *rotationWire) SealForRotation(acked uint64) bool  { return !a.running && a.completed <= acked }

type preparingAgent struct {
	stubAgent
	prepare func() (AgentSession, error)
}

func (a *preparingAgent) StartSession(context.Context, string) (AgentSession, error) {
	return a.prepare()
}

func TestTransportRotationBoundary(t *testing.T) {
	for _, when := range []string{"tail", "handoff", "background", "inline", "candidate", "prepare-error"} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, state, session, wire, p := wireEngine(t)
				a := &rotationWire{stoppedWire: wire}
				state.agentSession = a
				state.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
				if !session.TryLock() {
					t.Fatal("session lock")
				}
				defer session.Unlock()
				reserve := func() RotationOperation {
					op, err := e.sessions.PrepareRotation(wireKey, session.ID, "request", "switch", "next")
					if err != nil {
						t.Fatal(err)
					}
					return op
				}
				failTurn := func() {
					a.running = true
					close(a.done)
					a.events <- Event{Type: EventError, Error: io.ErrUnexpectedEOF}
					close(a.events)
				}
				switch when {
				case "candidate", "prepare-error":
					op := reserve()
					e.startUnsolicitedReader(state, session, e.sessions, wireKey, "")
					synctest.Wait()
					state.agent = &preparingAgent{prepare: func() (AgentSession, error) {
						a.running = true
						a.events <- Event{Type: EventText, Content: "keep B"}
						synctest.Wait()
						if when == "prepare-error" {
							a.running = false
							a.completed = 1
							close(a.done)
							a.events <- Event{Type: EventResult, Done: true}
							close(a.events)
							return nil, errors.New("candidate failed")
						}
						return &stubAgentSession{}, nil
					}}
					committed, _ := e.performRotation(state, session, e.sessions, wireKey, wireKey, op)
					if committed {
						e.cancel()
						t.Fatal("committed while B in flight")
					}
					if when == "candidate" {
						a.running = false
						a.completed = 1
						a.events <- Event{Type: EventResult, Done: true}
					}
					synctest.Wait()
					if got := strings.Join(p.getSent(), " "); strings.Count(got, "keep B") != 1 {
						t.Errorf("lost B: %q", got)
					}
				case "background":
					reserve()
					state.rotationOutcome = rotationTurnOutcome{Complete: true, Delivered: true}
					failTurn()
					e.startUnsolicitedReader(state, session, e.sessions, wireKey, "")
					synctest.Wait()
				default:
					var stop func()
					if when == "inline" {
						state.pendingMessages = []queuedMessage{{content: "second", platform: p, replyCtx: "second", msgSessionKey: wireKey}}
						stop = func() { reserve(); failTurn() }
					} else {
						reserve()
						if when == "handoff" {
							stop = failTurn
						}
					}
					a.completed = 1
					a.events <- Event{Type: EventResult, Done: true, Content: "A"}
					if when == "tail" {
						failTurn()
					}
					e.processInteractiveEvents(state, session, e.sessions, wireKey, "A", time.Now(), stop, nil, state.replyCtx)
					if when != "handoff" && state.rotationOutcome.Delivered {
						t.Errorf("inherited A %+v", state.rotationOutcome)
					}
					if e.finishScheduledRotation(state, session, e.sessions, wireKey, "", wireKey) {
						e.cancel()
						t.Fatal("switched after B failed")
					}
				}
				op, err := e.sessions.Rotation("request")
				if err != nil || op.Status != "FAILED" || e.sessions.LookupActive(wireKey) != session {
					t.Fatalf("rotation=%+v err=%v", op, err)
				}
			})
		})
	}
}

type acceptedWireStart struct{ error }

func (acceptedWireStart) TurnAccepted() bool { return true }

func TestTransportStartedReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, state, session, wire, p := wireEngine(t)
		sent := make(chan error, 1)
		sent <- acceptedWireStart{errors.New("invalid result")}
		go e.processInteractiveEvents(state, session, e.sessions, wireKey, "goal", time.Now(), nil, sent, state.replyCtx)
		synctest.Wait()
		wire.events <- Event{Type: EventResult, Done: true, Content: "real goal result"}
		synctest.Wait()
		if got := p.getSent(); len(got) != 1 || !strings.Contains(got[0], "real goal result") {
			t.Fatalf("missing real result: %v", got)
		}
	})
}

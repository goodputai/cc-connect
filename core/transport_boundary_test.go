package core

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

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
		s.pending = &pendingPermission{backend: a, Resolved: make(chan struct{})}
		click := &Message{SessionKey: wireKey, IsPermissionResponse: true}
		finished := make(chan bool, 1)
		go func() { finished <- e.handlePendingPermission(p, click, "allow", wireKey) }()
		<-a.answer
		duplicate := e.handlePendingPermission(p, click, "allow", wireKey)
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

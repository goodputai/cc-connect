package core

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
)

// Only the agent is a double. Drive both queue reports and the post-Done
// backlog through the same ownership handshake as an actual Codex adapter.
type auditNativeWire struct {
	*rotationWire
	ack          uint64
	writes       int
	reservations int
}
type auditNativeInput struct {
	*auditNativeWire
	ready chan struct{}
}

func (w *auditNativeWire) SetWorkStateCallback(func()) {}
func (w *auditNativeWire) AcknowledgeNative(n uint64)  { w.ack = n }
func (w *auditNativeWire) ReserveInput(acked uint64) (NativeInput, error) {
	w.reservations++
	if w.running || w.completed != acked {
		return nil, errors.New("pre-write refusal")
	}
	return &auditNativeInput{w, make(chan struct{})}, nil
}
func (a *auditNativeInput) Send(string, string, []ImageAttachment, []FileAttachment) error {
	a.writes++
	a.running = true
	close(a.ready)
	return nil
}
func (a *auditNativeInput) SetGoal(string) (GoalInfo, error) { panic("not a goal") }
func (a *auditNativeInput) Ready() <-chan struct{}           { return a.ready }
func (a *auditNativeInput) Outcome() error                   { <-a.ready; return nil }
func (a *auditNativeInput) Release()                         {}
func (w *auditNativeWire) finish(text string, successor bool) {
	w.running = successor
	w.completed++
	w.events <- Event{Type: EventResult, Done: true, Content: text}
}
func auditEngine(t *testing.T) (*Engine, *interactiveState, *Session, *auditNativeWire, *replyCtxRecordingPlatform) {
	e, s, session, w, _ := wireEngine(t)
	a := &auditNativeWire{rotationWire: &rotationWire{stoppedWire: w}}
	p := &replyCtxRecordingPlatform{}
	p.n = "test"
	s.platform, s.replyCtx, s.agentSession, s.nativeOwner = p, "A", a, a
	session.SetAgentSessionID(a.CurrentSessionID(), e.agent.Name())
	e.watchTopicWork(wireKey, s)
	if !session.TryLock() {
		t.Fatal("session lock")
	}
	return e, s, session, a, p
}

func TestR7AuditQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, s, session, w, p := auditEngine(t)
		w.running = true
		e.startUnsolicitedReader(s, session, e.sessions, wireKey, "")
		q := &queueTurnObservation{ended: make(chan queueTurnReport, 1)}
		go e.processInteractiveMessage(p, &Message{SessionKey: wireKey, Content: "Q", ReplyCtx: "Q", queueTurn: q}, session)
		synctest.Wait()
		if len(q.ended) != 1 {
			t.Fatal("Q incorrectly waiting on B")
		}
		if got := <-q.ended; got.Status != "failed" || got.Reason != "start_failed" || got.Tail != "" {
			t.Fatal(got)
		}
		w.finish("B-tail", false)
		synctest.Wait()
		if w.writes != 0 || w.reservations != 1 || session.Busy() || w.ack != 1 {
			t.Fatalf("writes=%d reservations=%d ack=%d busy=%t", w.writes, w.reservations, w.ack, session.Busy())
		}
		auditDelivery(t, p, "B-tail", "A")
	})
}

func auditDelivery(t *testing.T, p *replyCtxRecordingPlatform, text, who string) {
	t.Helper()
	n := 0
	for _, r := range p.recordedEvents() {
		if strings.Contains(r.content, text) {
			n++
			if r.replyCtx != who {
				t.Errorf("delivered %q to %v", text, r.replyCtx)
			}
		}
	}
	if n != 1 {
		t.Errorf("want one %s for %s, got %+v", text, who, p.recordedEvents())
	}
}
func TestR7AuditInline(t *testing.T) {
	for _, b := range []bool{true, false} {
		t.Run(map[bool]string{true: "native_successor", false: "two_foreground_turns"}[b], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, _, session, w, p := auditEngine(t)
				go e.processInteractiveMessage(p, &Message{SessionKey: wireKey, Content: "first", ReplyCtx: "A"}, session)
				synctest.Wait()
				if w.writes != 1 {
					t.Fatal("first not started")
				}
				if !e.queueMessageForBusySession(p, &Message{SessionKey: wireKey, Content: "next", ReplyCtx: "Q"}, wireKey) {
					t.Fatal("queue")
				}
				w.finish("A-tail", b)
				synctest.Wait()
				text, rc, n := "Q-tail", "Q", 2
				if b {
					text, rc, n = "B-tail", "A", 1
				}
				if w.reservations != 2 || w.writes != n {
					t.Fatalf("writes=%d reservations=%d calls=%v", w.writes, w.reservations, p.recordedEvents())
				}
				w.finish(text, false)
				synctest.Wait()
				auditDelivery(t, p, "A-tail", "A")
				auditDelivery(t, p, text, rc)
				if session.Busy() || w.ack != 2 {
					t.Fatalf("locked=%t ack=%d", session.Busy(), w.ack)
				}
			})
		})
	}
}

// A queued auto-goal recovering through processRotationFailureQueue has
// no goalStarted callback and no foreground Done. Only its native batch
// supplies an authorized reply destination.
type auditDeferredWire struct {
	*auditNativeWire
	batch []DeferredMessage
}

func (a *auditDeferredWire) GetGoal() GoalInfo                { return GoalInfo{} }
func (a *auditDeferredWire) SetGoal(string) (GoalInfo, error) { panic("no direct SetGoal for backlog") }
func (a *auditDeferredWire) ClearGoal() error                 { return nil }
func (a *auditDeferredWire) PendingMidTurnMessages() int      { return len(a.batch) }
func (a *auditDeferredWire) ClearMidTurnMessages() int        { n := len(a.batch); a.batch = nil; return n }
func (a *auditDeferredWire) EnqueueMidTurn(m DeferredMessage) error {
	a.batch = append(a.batch, m)
	return nil
}
func TestNativeInputRotationBacklog(t *testing.T) {
	for _, cleared := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			e, s, session, w, p := auditEngine(t)
			a := &auditDeferredWire{auditNativeWire: w}
			s.agentSession = a
			s.nativeOwner = nil
			s.eventsNeedResync = true
			s.rotationRecovery = true
			s.pendingMessages = []queuedMessage{{msgSessionKey: wireKey, content: "next", platform: p, replyCtx: "Q", goalAuto: true, goalObjective: true,
				goalStamp: s.stampGoalLocked(wireKey, nil, nil), files: []FileAttachment{{FileName: "a.txt"}}, images: []ImageAttachment{{MimeType: "image/png"}}}}
			if cleared {
				s.goalSeq++
			}
			go e.processRotationFailureQueue(s, session, e.sessions, wireKey)
			synctest.Wait()
			if session.Busy() || w.writes != 0 {
				t.Fatal("queued input took over foreground")
			}
			if cleared {
				if len(a.batch) != 0 {
					t.Fatal("revived cleared goal")
				}
				return
			}
			if len(a.batch) != 1 {
				t.Fatal("missing deferred goal")
			}
			b := a.batch[0]
			if len(b.Files) != 1 || len(b.Images) != 1 || b.Target == nil || b.Target.replyCtx != "Q" {
				t.Fatal("lost attachments or target")
			}
			b.Notify(DeferredSent, nil)
			w.completed++
			w.events <- Event{Type: EventResult, Done: true, Content: "batch answer", DeferredTarget: b.Target}
			synctest.Wait()
			auditDelivery(t, p, "batch answer", "Q")
			if w.ack != 1 {
				t.Fatal("lost deferred acknowledgement")
			}
		})
	}
}

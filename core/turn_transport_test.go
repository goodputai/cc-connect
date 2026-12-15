package core

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type stoppedWire struct {
	*controllableAgentSession
	done    chan struct{}
	answer  chan struct{}
	release chan struct{}
}

func (a *stoppedWire) TransportDone() <-chan struct{} { return a.done }
func (a *stoppedWire) TransportError() error {
	select {
	case <-a.done:
		return io.ErrUnexpectedEOF
	default:
		return nil
	}
}
func (a *stoppedWire) Alive() bool  { return a.TransportError() == nil }
func (a *stoppedWire) Close() error { return nil }
func (a *stoppedWire) RespondPermission(string, PermissionResult) error {
	if a.answer != nil {
		close(a.answer)
		<-a.release
	}
	return nil
}

const wireKey = "test:chat:user"

func wireEngine(t *testing.T) (*Engine, *interactiveState, *Session, *stoppedWire, *stubPlatformEngine) {
	t.Helper()
	p := &stubPlatformEngine{n: "test"}
	e := NewEngine("test", &stubAgent{}, []Platform{p}, "", LangEnglish)
	t.Cleanup(func() { e.Stop() })
	a := &stoppedWire{controllableAgentSession: newControllableSession("wire"), done: make(chan struct{})}
	s := &interactiveState{platform: p, replyCtx: "original", agentSession: a}
	e.interactiveStates[wireKey] = s
	session := e.sessions.GetOrCreateActive(wireKey)
	return e, s, session, a, p
}

type acknowledgedStart struct{ error }

func (acknowledgedStart) TurnCompleted() bool { return true }

func TestTransportReceiptOrdering(t *testing.T) {
	for _, failedSave := range []bool{false, true} {
		for _, first := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				e, s, session, a, p := wireEngine(t)
				sent := make(chan error, 1)
				q := &queueTurnObservation{ended: make(chan queueTurnReport, 1)}
				done := make(chan struct{})
				var ack error = acknowledgedStart{io.EOF}
				if failedSave {
					ack = inputReceiptError{io.ErrShortWrite}
				}
				go func() {
					defer close(done)
					e.processInteractiveEvents(s, session, e.sessions, wireKey, "msg", time.Now(), nil, sent, s.replyCtx, interactiveTurnTracking{queueTurn: q})
				}()
				if first {
					sent <- ack
					synctest.Wait()
				}
				a.events <- Event{Type: EventResult, Done: true, Content: "answer"}
				synctest.Wait()
				if !first {
					time.Sleep(6 * time.Second)
					synctest.Wait()
					if len(q.ended) != 0 {
						t.Fatal("Goal classified before the pending Send settled")
					}
					sent <- ack
				}
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Fatal("turn did not exit")
				}
				select {
				case report := <-q.ended:
					if report.Status != "done" || (report.Reason == "delivery_unconfirmed") != failedSave || s.rotationOutcome.Delivered == failedSave {
						t.Fatalf("receipt first=%v failedSave=%v report=%+v outcome=%+v", first, failedSave, report, s.rotationOutcome)
					}
				default:
					t.Fatal("no result")
				}
				if got := strings.Join(p.getSent(), " "); strings.Count(got, "answer") != 1 || strings.Contains(got, "EOF") {
					t.Fatal(got)
				}
			})
		}
	}
}

func TestTransportInitialReceipt(t *testing.T) {
	for _, fail := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "sessions.json")
		sm := NewSessionManager(path)
		old := sm.GetOrCreateActive(wireKey)
		op, err := sm.PrepareRotation(wireKey, old.ID, "req", "test", "go")
		if err != nil {
			t.Fatal(err)
		}
		session, err := sm.CommitRotation(op)
		if err != nil {
			t.Fatal(err)
		}
		session.Unlock()
		if err = sm.SetFirstInputState(session, "in_flight"); err != nil {
			t.Fatal(err)
		}
		if fail {
			if err = os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err = os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
		}
		err = recordInputReceipt(sm, session, acknowledgedStart{io.ErrUnexpectedEOF})
		if fail {
			var saveErr inputReceiptError
			if !errors.As(err, &saveErr) || session.FirstInput().State != "in_flight" {
				t.Fatalf("lost save error: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		restored := NewSessionManager(path).LookupActive(wireKey)
		if restored == nil || restored.FirstInput().State != "accepted" {
			t.Fatal("first message would block subsequent input")
		}
	}
}

func TestTransportClosedBeforeStarted(t *testing.T) {
	e, s, session, a, p := wireEngine(t)
	close(a.done)
	close(a.events)
	e.processInteractiveEvents(s, session, e.sessions, wireKey, "msg", time.Now(), nil, make(chan error), s.replyCtx)
	if got := strings.Join(p.getSent(), " "); strings.Count(got, io.ErrUnexpectedEOF.Error()) != 1 {
		t.Fatal(got)
	}
}

func TestTransportDrainNativeSuccessor(t *testing.T) {
	for _, firstFails := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			e, s, session, a, p := wireEngine(t)
			if _, err := e.sessions.PrepareRotation(wireKey, session.ID, "req", "switch", "next"); err != nil {
				t.Fatal(err)
			}
			a.events = make(chan Event, 128)
			ok := Event{Type: EventResult, Done: true, Content: "answer"}
			failed := Event{Type: EventError, Done: true, Error: errors.New("native failure")}
			first, last := ok, failed
			if firstFails {
				first, last = last, first
			}
			a.events <- first
			for range 127 {
				a.events <- Event{Type: EventThinking}
			}
			go func() { a.events <- last; close(a.events) }()
			close(a.done)
			synctest.Wait()
			e.processInteractiveEvents(s, session, e.sessions, wireKey, "msg", time.Now(), nil, nil, s.replyCtx)
			synctest.Wait()
			got := strings.Join(p.getSent(), " ")
			if len(a.events) != 0 || strings.Count(got, "answer") != 1 || strings.Count(got, "native failure") != 1 || s.rotationOutcome.Delivered || !s.eventsNeedResync {
				t.Fatalf("messages=%q outcome=%+v pending=%d", got, s.rotationOutcome, len(a.events))
			}
		})
	}
}

func TestTransportPermissionResumesOnDisconnect(t *testing.T) {
	for _, when := range []string{"before", "waiting", "click", "stop"} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, s, session, a, p := wireEngine(t)
				a.events <- Event{Type: EventPermissionRequest, RequestID: "ask", ToolName: "permission"}
				if when == "before" {
					close(a.done)
				}
				finished := make(chan struct{})
				go func() {
					defer close(finished)
					e.processInteractiveEvents(s, session, e.sessions, wireKey, "msg", time.Now(), nil, nil, s.replyCtx)
				}()
				synctest.Wait()
				if when != "before" && s.pending == nil {
					t.Fatal("permission was not pending")
				}
				if when == "click" {
					a.answer = make(chan struct{})
					a.release = make(chan struct{})
					go e.handlePendingPermission(p, &Message{SessionKey: wireKey, IsPermissionResponse: true}, "perm:allow:"+s.pending.nonce, wireKey)
					<-a.answer
					e.handlePendingPermission(p, &Message{SessionKey: wireKey, IsPermissionResponse: true}, "perm:allow:"+s.pending.nonce, wireKey)
				}
				if when == "stop" {
					s.markStopped()
				} else {
					if when != "before" {
						close(a.done)
					}
					a.events <- Event{Type: EventResult, Content: "tail-answer", Done: true}
					close(a.events)
				}
				synctest.Wait()
				select {
				case <-finished:
				default:
					t.Fatal("permission wait retained reader")
				}
				if s.pending != nil {
					t.Fatal("stale permission")
				}
				if when == "click" {
					newer := &pendingPermission{Resolved: make(chan struct{})}
					s.mu.Lock()
					s.pending = newer
					s.agentSession = nil
					s.mu.Unlock()
					close(a.release)
					synctest.Wait()
					if s.pending != newer {
						t.Fatal("old callback cleared replacement")
					}
				}
				if when != "stop" && strings.Count(strings.Join(p.getSent(), " "), "tail-answer") != 1 {
					t.Fatal("terminal after approval lost")
				}
			})
		})
	}
}

func TestTransportBackgroundReleasesWorkspace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, s, session, a, _ := wireEngine(t)
		e.workspacePool = newWorkspacePool(time.Hour)
		ws := e.workspacePool.GetOrCreate("test-workspace")
		ctx, cancel := context.WithCancel(e.ctx)
		done := make(chan struct{})
		go e.runUnsolicitedReader(ctx, cancel, done, s, a, session, e.sessions, wireKey, "test-workspace", sendTarget{platform: s.platform, replyCtx: s.replyCtx}, s.topicWork)
		a.events <- Event{Type: EventThinking, Content: "progress"}
		synctest.Wait()
		if !ws.HasActiveTurn() {
			t.Fatal("test never claimed workspace")
		}
		close(a.done)
		close(a.events)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("reader leaked")
		}
		if ws.HasActiveTurn() {
			t.Fatal("workspace remained active")
		}
	})
}

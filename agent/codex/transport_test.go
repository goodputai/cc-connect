package codex

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// No response to the initial start. The native turn may already have
// finished while the worker is still waiting to dispatch the attachments.
func TestTransportSettlement(t *testing.T) {
	for _, end := range []string{"eof", "read-error", "timeout", "close", "parent"} {
		t.Run(end, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, _ := newDeferredRPC(t)
				s.currentTurn = ""
				s.stdin = &steerRPCWriter{write: func([]byte) {}}
				sent := make(chan error, 1)
				go func() { sent <- s.Send("first", "first", nil, nil) }()
				synctest.Wait()
				startDeferredTurn(s, "foreground")
				out := make(chan string, 6)
				for _, id := range []string{"a", "b"} {
					if err := s.EnqueueMidTurn(core.DeferredMessage{MessageID: id, Files: []core.FileAttachment{{FileName: "f"}}, Notify: func(status string, err error) {
						// Call back into queue APIs after ownership transfer.
						s.PendingMidTurnMessages()
						if err != nil {
							out <- id + ":" + err.Error()
						} else {
							out <- id + ":" + status
						}
					}}); err != nil {
						t.Fatal(err)
					}
				}
				s.handleNotification("turn/completed", []byte(`{"threadId":"thread-1","turn":{"id":"foreground","status":"failed","error":{"message":"native failure"}}}`))
				synctest.Wait()
				if s.PendingMidTurnMessages() != 2 || len(out) != 0 {
					t.Fatal("queue escaped pending start")
				}
				switch end {
				case "timeout":
					time.Sleep(appServerRequestTimeout + time.Second)
				case "close":
					_ = s.Close()
				case "parent":
					s.cancel()
				default:
					var in io.Reader = strings.NewReader("")
					if end == "read-error" {
						in = transportBrokenReader{}
					}
					s.wg.Add(1)
					go s.readLoop(in)
				}
				synctest.Wait()
				explicit := end == "parent" || end == "close"
				if end == "parent" {
					_ = s.Close()
					synctest.Wait()
				}
				if len(sent) != 1 || s.Alive() || s.PendingMidTurnMessages() != 0 || len(out) != 2 {
					t.Fatalf("send=%d alive=%v queued=%d callbacks=%d", len(sent), s.Alive(), s.PendingMidTurnMessages(), len(out))
				}
				err := <-sent
				if err == nil {
					t.Fatal("lost start error")
				}
				if !explicit {
					var completed interface{ TurnCompleted() bool }
					if !errors.As(err, &completed) || !completed.TurnCompleted() {
						t.Errorf("lost native outcome: %v", err)
					}
				}
				for _, id := range []string{"a", "b"} {
					msg := <-out
					if !strings.HasPrefix(msg, id+":") || explicit != (msg == id+":"+core.DeferredCanceled) || !explicit && !strings.Contains(err.Error(), strings.TrimPrefix(msg, id+":")) {
						t.Errorf("settlement %q vs %v", msg, err)
					}
				}
				ev := <-s.events
				if !ev.Done || ev.Error == nil || ev.Error.Error() != "native failure" {
					t.Fatalf("terminal %+v", ev)
				}
				select {
				case _, ok := <-s.events:
					if ok {
						t.Fatal("unexpected second event")
					}
				default:
					t.Error("reader still blocked after final event")
				}
				_ = s.Close()
				synctest.Wait()
				if len(out) != 0 {
					t.Fatal("duplicate callbacks")
				}
			})
		})
	}
}

type transportBrokenReader struct{}

func (transportBrokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestTransportStartTimeoutReleasesReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		s.stdin = &steerRPCWriter{write: func([]byte) {}}
		out := make(chan string, 1)
		if err := s.EnqueueMidTurn(core.DeferredMessage{Files: []core.FileAttachment{{FileName: "f"}}, Notify: deferredNotify(out)}); err != nil {
			t.Fatal(err)
		}
		s.completeTurn()
		<-s.events
		exited := make(chan struct{})
		go func() {
			for range s.Events() {
			}
			close(exited)
		}()
		synctest.Wait()
		time.Sleep(appServerRequestTimeout + time.Second)
		synctest.Wait()
		select {
		case <-exited:
		default:
			t.Error("background reader retained after start timeout")
		}
		awaitDeferred(t, out, "codex app-server turn/start: turn/start timed out")
	})
}

func TestTransportOverflowEOF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		s := &appServerSession{ctx: ctx, cancel: cancel, events: make(chan core.Event, 1), currentTurn: "p", pendingMsgs: []string{"answer"}}
		s.alive.Store(true)
		s.threadID.Store("t")
		defer s.Close()
		s.emit(core.Event{Type: core.EventThinking})
		s.wg.Add(1)
		go s.readLoop(strings.NewReader(`{"method":"turn/completed","params":{"threadId":"t","turn":{"id":"p","status":"completed"}}}`))
		synctest.Wait()
		if s.Alive() {
			t.Fatal("session survived EOF")
		}
		if ev := <-s.events; ev.Type != core.EventThinking {
			t.Fatal(ev)
		}
		if ev := <-s.events; ev.Content != "answer" {
			t.Fatal(ev)
		}
		if ev := <-s.events; ev.Type != core.EventResult || !ev.Done {
			t.Fatal(ev)
		}
		synctest.Wait()
		select {
		case _, ok := <-s.events:
			if ok {
				t.Fatal("duplicate terminal")
			}
		default:
			t.Error("EOF did not seal overflow")
		}
	})
}

func TestTransportInFlightAndWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		s.stdin = &steerRPCWriter{write: func([]byte) {}}
		out := make(chan string, 4)
		for _, id := range []string{"in-flight", "waiting"} {
			err := s.EnqueueMidTurn(core.DeferredMessage{MessageID: id, Prompt: id, Notify: func(status string, err error) {
				// Re-enter the delivery lock from each callback.
				s.ClearMidTurnMessages()
				if err == nil || status == core.DeferredCanceled {
					out <- "wrong disposition"
					return
				}
				if !errors.Is(err, io.EOF) {
					out <- "wrong cause"
					return
				}
				out <- id
			}})
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		if s.queueInFlight != 1 || len(s.messageQueue) != 1 {
			t.Fatalf("unexpected setup: %d %d", s.queueInFlight, len(s.messageQueue))
		}
		s.wg.Add(1)
		go s.readLoop(strings.NewReader(""))
		synctest.Wait()
		s.Close()
		synctest.Wait()
		if len(out) != 2 || s.PendingMidTurnMessages() != 0 {
			t.Fatalf("notifications=%d pending=%d", len(out), s.PendingMidTurnMessages())
		}
		got := map[string]bool{<-out: true}
		got[<-out] = true
		if !got["in-flight"] || !got["waiting"] {
			t.Fatalf("wrong settlements: %v", got)
		}
	})
}

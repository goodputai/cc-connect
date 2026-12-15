package codex

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestTransportDeferredWinner(t *testing.T) {
	for _, mode := range []string{"insert-close", "send-close", "insert-eof", "denied-eof", "denied-close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, _ := newDeferredRPC(t)
				result := json.RawMessage("{}")
				want := core.DeferredInserted
				if mode == "send-close" {
					s.currentTurn, s.goalObjective, s.goalStatus = "", "", ""
					result = json.RawMessage(`{"turn":{"id":"input"}}`)
					want = core.DeferredSent
				}
				if strings.HasPrefix(mode, "denied") {
					want = "codex app-server turn/steer: refused"
				}
				s.stdin = &steerRPCWriter{write: func([]byte) {
					response := rpcResponseEnvelope{ID: 1, Result: result}
					if strings.HasPrefix(mode, "denied") {
						response.Error = &rpcError{Message: "refused"}
					}
					s.handleResponse(response)
					// Write has not returned. The peer already acknowledged this ID.
					if strings.HasSuffix(mode, "close") {
						s.stopTransport(context.Canceled)
					} else {
						s.stopTransport(io.EOF)
					}
				}}
				out := make(chan string, 2)
				if err := s.EnqueueMidTurn(core.DeferredMessage{Prompt: "once", Notify: deferredNotify(out)}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				awaitDeferred(t, out, want)
				if len(out) != 0 || s.PendingMidTurnMessages() != 0 {
					t.Fatal("batch settled twice")
				}
			})
		})
	}
}

func TestTransportRejectRecycledID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		s.completeTurn()
		s.stdin = &steerRPCWriter{write: func([]byte) {
			s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"turn":{"id":"turn-1"}}`)})
		}}
		err := s.Send("new", "B", nil, nil)
		if err == nil || s.Alive() {
			t.Fatalf("new request accepted stale turn: alive=%v err=%v", s.Alive(), err)
		}
	})
}
func TestTransportOneNativeStart(t *testing.T) {
	for _, methods := range [][2]string{{"thread/goal/set", "turn/start"}, {"turn/start", "thread/goal/set"}, {"thread/goal/set", "thread/goal/set"}} {
		t.Run(methods[0]+"-then-"+methods[1], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, _ := newDeferredRPC(t)
				s.currentTurn = ""
				var writes int
				s.stdin = &steerRPCWriter{write: func([]byte) { writes++ }}
				first, second := make(chan error, 1), make(chan error, 1)
				go func() { first <- s.request(methods[0], nil, nil) }()
				synctest.Wait()
				go func() { second <- s.request(methods[1], nil, nil) }()
				synctest.Wait()
				startDeferredTurn(s, "A")
				s.completeTurn()
				for _, id := range []int64{1, 2} {
					s.handleResponse(rpcResponseEnvelope{ID: id, Error: &rpcError{Message: "denied"}})
				}
				err1, err2 := <-first, <-second
				var ack interface{ TurnCompleted() bool }
				if writes != 1 || !errors.As(err1, &ack) || !ack.TurnCompleted() || !errors.Is(err2, errTurnBusy) || errors.As(err2, &ack) {
					t.Fatalf("writes=%d first=%v second=%v", writes, err1, err2)
				}
			})
		})
	}
}

func TestTransportUnboundGoal(t *testing.T) {
	for _, when := range []string{"timeout", "decode", "done-decode", "denied", "null", "{}", `{"goal":null}`} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, _ := newDeferredRPC(t)
				s.currentTurn = ""
				var writes int
				s.stdin = &steerRPCWriter{write: func([]byte) { writes++ }}
				res := make(chan error, 1)
				go func() { _, err := s.SetGoal("A"); res <- err }()
				synctest.Wait()
				switch when {
				case "timeout":
					time.Sleep(appServerRequestTimeout + time.Second)
				case "done-decode", "decode":
					if when == "done-decode" {
						startDeferredTurn(s, "A")
						s.completeTurn()
					}
					s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage("42")})
				case "denied":
					s.handleResponse(rpcResponseEnvelope{ID: 1, Error: &rpcError{Message: "denied"}})
				default:
					s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(when)})
				}
				err := <-res
				var ack interface{ TurnCompleted() bool }
				if err == nil || errors.As(err, &ack) != (when == "done-decode") {
					t.Fatalf("lost outcome: %v", err)
				}
				if when == "denied" || when == "done-decode" {
					if !s.Alive() {
						t.Fatal("known outcome killed transport")
					}
					return
				}
				go func() { res <- s.Send("B", "id", nil, nil) }()
				synctest.Wait()
				startDeferredTurn(s, "A")
				s.completeTurn()
				s.handleResponse(rpcResponseEnvelope{ID: 2, Error: &rpcError{Message: "B denied"}})
				err = <-res
				if writes != 1 || s.Alive() || err == nil || errors.As(err, &ack) {
					t.Fatalf("reused unknown Goal: writes=%d alive=%v err=%v", writes, s.Alive(), err)
				}
			})
		})
	}
}

func TestTransportSteerTimeoutDoesNotReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		var writes int
		s.stdin = &steerRPCWriter{write: func(b []byte) {
			writes++
			if !strings.Contains(string(b), "expectedTurnId") {
				t.Error(string(b))
			}
		}}
		out := make(chan string, 2)
		if err := s.EnqueueMidTurn(core.DeferredMessage{Prompt: "ONE", Notify: deferredNotify(out)}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(appServerRequestTimeout + time.Second)
		synctest.Wait()
		s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage("{}")})
		s.completeTurn()
		startDeferredTurn(s, "B")
		synctest.Wait()
		if writes != 1 || !s.Alive() || len(out) != 1 || s.PendingMidTurnMessages() != 0 {
			s.Close()
			t.Fatalf("steer writes=%d callbacks=%d", writes, len(out))
		}
		if result := <-out; !strings.Contains(result, "timed out") {
			t.Fatal(result)
		}
	})
}

func TestTransportSealForRotation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		s.goalObjective, s.goalStatus = "", ""
		seal, ok := any(s).(interface{ SealForRotation(uint64) bool })
		if !ok {
			t.Fatal("no rotation seal")
		}
		if seal.SealForRotation(0) {
			t.Fatal("sealed running turn")
		}
		s.completeTurn()
		if seal.SealForRotation(0) {
			t.Fatal("sealed undelivered turn")
		}
		if !seal.SealForRotation(1) {
			t.Fatal("refused confirmed delivery")
		}
		startDeferredTurn(s, "late")
		if s.GoalTurnRunning() || s.Send("late", "", nil, nil) == nil {
			t.Fatal("accepted work after seal")
		}
	})
}

func TestTransportPSUsesForegroundTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newTopicLifecycleFixture(t)
		f.send("", "first")
		synctest.Wait()
		f.send("", "/ps note")
		synctest.Wait()
		rpcs := f.rpcSnapshot()
		if len(rpcs) != 2 || rpcs[0].method != "turn/start" || rpcs[1].method != "turn/steer" || rpcs[1].expected != "native-main-input" || rpcs[1].text != "note" {
			t.Errorf("wrong wire requests: %+v", rpcs)
		}
		f.finishNative("", "answer", false)
		synctest.Wait()
		if !f.p.saw("", "answer") {
			t.Fatal(f.p.snapshot())
		}
	})
}

func TestTransportDelayedGoalReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, r := newDeferredRPC(t)
		s.currentTurn, s.goalObjective, s.goalStatus = "", "", ""
		r.holdMethod = "thread/goal/set"
		r.holdStarted, r.releaseReply = make(chan struct{}), make(chan struct{})
		out := make(chan string, 2)
		started := make(chan error, 1)
		go func() { _, err := s.SetGoal("A"); started <- err }()
		<-r.holdStarted
		if err := s.EnqueueMidTurn(core.DeferredMessage{Files: []core.FileAttachment{{FileName: "a"}}, Notify: deferredNotify(out)}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		methods, _ := r.snapshot()
		close(r.releaseReply)
		if err := <-started; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(methods) != 1 || len(out) != 0 || s.PendingMidTurnMessages() != 1 {
			t.Fatalf("bypassed pending goal: %v", methods)
		}
		startDeferredTurn(s, "A")
		s.completeTurn()
		synctest.Wait()
		awaitDeferred(t, out, core.DeferredSent)
		methods, _ = r.snapshot()
		if len(methods) != 2 || methods[1] != "turn/start" {
			t.Fatal(methods)
		}
	})
}
func TestTransportStartedMalformedGoal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := newDeferredRPC(t)
		s.currentTurn = ""
		s.stdin = &steerRPCWriter{write: func([]byte) {}}
		result := make(chan error, 1)
		go func() { _, err := s.SetGoal("goal"); result <- err }()
		synctest.Wait()
		startDeferredTurn(s, "A")
		s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"goal":null}`)})
		err := <-result
		var accepted interface{ TurnAccepted() bool }
		if !errors.As(err, &accepted) || !accepted.TurnAccepted() || !s.Alive() {
			t.Fatalf("active turn orphaned: %v", err)
		}
		s.completeTurn()
		if ev := <-s.events; !ev.Done || ev.Type != core.EventResult {
			t.Fatal(ev)
		}
	})
}

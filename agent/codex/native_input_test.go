package codex

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func idleRPC(t *testing.T) *appServerSession {
	s, _ := newDeferredRPC(t)
	s.currentTurn, s.goalObjective, s.goalStatus, s.turnSequence = "", "", "", 0
	return s
}
func reserve(t *testing.T, s *appServerSession) core.NativeInput {
	t.Helper()
	a, err := s.ReserveInput(0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Release)
	return a
}

func TestNativeInputReceipt(t *testing.T) {
	for _, scenario := range []string{"before_write", "done_first", "response_first", "wrong_id", "refused", "eof"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := idleRPC(t)
				a := reserve(t, s)
				n := 0
				s.stdin = &steerRPCWriter{write: func([]byte) {
					n++
					if scenario == "response_first" {
						s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"turn":{"id":"A"}}`)})
					}
					startDeferredTurn(s, "A")
					s.finishTurn(nil)
					if scenario == "response_first" {
						return
					}
					if len(s.events) != 0 {
						panic("published before response")
					}
					switch scenario {
					case "eof":
						s.stopTransport(io.EOF)
					case "refused":
						s.handleResponse(rpcResponseEnvelope{ID: 1, Error: &rpcError{Message: "refused"}})
					case "wrong_id":
						s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"turn":{"id":"B"}}`)})
					default:
						s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"turn":{"id":"A"}}`)})
					}
				}}
				if scenario == "before_write" {
					startDeferredTurn(s, "A")
					s.finishTurn(nil)
					synctest.Wait()
					if len(s.events) != 0 {
						t.Fatal("reader handoff lost pause")
					}
				}
				err := a.Send("prompt", "", nil, nil)
				synctest.Wait()
				if scenario == "before_write" && n != 0 {
					t.Fatal("wrote after losing reservation")
				}
				success := scenario == "done_first" || scenario == "response_first"
				if (a.Outcome() == nil) != success || (err == nil) != success {
					t.Fatalf("err=%v outcome=%v", err, a.Outcome())
				}
				a.Release()
				synctest.Wait()
				if scenario == "wrong_id" || scenario == "eof" {
					if s.Alive() || len(s.events) != 0 {
						t.Fatal("ambiguous result still available")
					}
				} else if len(s.events) != 1 || !(<-s.events).Done {
					t.Fatal("lost or repeated terminal event")
				}
			})
		})
	}
}

func goalRPC(s *appServerSession) {
	s.stdin = &steerRPCWriter{write: func([]byte) {
		s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"goal":{"threadId":"thread-1","status":"active","objective":"Q"}}`)})
	}}
}
func TestNativeInputGoal(t *testing.T) {
	for _, scenario := range []string{"fresh", "resume_linked", "resume_missing", "repeated_goal", "timeout", "clear", "stop", "worker_timeout"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := idleRPC(t)
				goalRPC(s)
				s.resumed = strings.HasPrefix(scenario, "resume") || scenario == "repeated_goal"
				if scenario == "repeated_goal" {
					s.goalObjective = "Q"
					s.goalStatus = "complete"
				}
				if scenario == "worker_timeout" {
					out := make(chan string, 2)
					if err := s.EnqueueMidTurn(core.DeferredMessage{GoalObjective: "Q", AsGoal: true, Target: &core.DeferredTarget{}, Notify: deferredNotify(out)}); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if len(out) != 0 || s.PendingMidTurnMessages() != 1 {
						t.Fatal("worker claimed unstarted goal")
					}
					time.Sleep(core.NativeGoalIdleTimeout)
					synctest.Wait()
					if s.Alive() || len(out) != 1 || !strings.Contains(<-out, "not confirmed") || s.PendingMidTurnMessages() != 0 {
						t.Fatal("worker failed to settle timeout")
					}
					return
				}
				a := reserve(t, s)
				if _, err := a.SetGoal("Q"); err != nil {
					t.Fatal(err)
				}
				select {
				case <-a.Ready():
					t.Fatal("goal response alone cannot authorize a reader")
				default:
				}
				switch scenario {
				case "timeout":
					time.Sleep(core.NativeGoalIdleTimeout)
				case "clear":
					_, notify := s.CancelQueuedGoals()
					notify()
				case "stop":
					s.stopTransport(io.EOF)
				default:
					startDeferredTurn(s, "A")
					if s.resumed {
						select {
						case <-a.Ready():
							t.Fatal("resume needs linked goal")
						default:
						}
						if scenario != "resume_missing" {
							s.handleNotification("thread/goal/updated", json.RawMessage(`{"threadId":"thread-1","turnId":"A","goal":{"threadId":"thread-1","objective":"Q","status":"active"}}`))
						}
						s.finishTurn(nil)
					}
				}
				synctest.Wait()
				success := scenario == "fresh" || scenario == "resume_linked"
				select {
				case <-a.Ready():
				default:
					t.Fatal("goal abandoned without settlement")
				}
				if (a.Outcome() == nil) != success || s.Alive() != success {
					t.Fatalf("outcome=%v alive=%t", a.Outcome(), s.Alive())
				}
			})
		})
	}
}

func TestApprovalLease(t *testing.T) {
	for _, method := range []string{"item/commandExecution/requestApproval", "item/permissions/requestApproval", "item/tool/requestUserInput"} {
		for _, end := range []string{"interrupted", "failed", "timeout", "respond"} {
			t.Run(method+"/"+end, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s, _ := newDeferredRPC(t)
					writes := 0
					s.stdin = &steerRPCWriter{write: func(_ []byte) { writes++ }}
					request := func(thread, turn string) {
						s.handleServerRequest(serverRequestProbe(t, "91", method, map[string]any{"threadId": thread, "turnId": turn, "questions": []any{map[string]any{"id": "q", "question": "which", "options": []any{map[string]any{"label": "yes"}}}}}))
					}
					request("another", "turn-1")
					request("thread-1", "wrong")
					synctest.Wait()
					if len(s.events) != 0 || writes != 2 {
						t.Fatalf("foreign approval leaked, writes=%d", writes)
					}
					request("thread-1", "turn-1")
					a := (<-s.events).Permission
					allow := core.PermissionResult{Behavior: "allow"}
					switch end {
					case "interrupted", "failed":
						s.handleNotification("turn/completed", json.RawMessage(fmt.Sprintf(`{"threadId":"thread-1","turn":{"id":"turn-1","status":"%s"}}`, end)))
						if !(<-s.events).Done {
							t.Fatal("no terminal event")
						}
						startDeferredTurn(s, "B")
					case "timeout":
						time.Sleep(5 * time.Minute)
					case "respond":
						if err := a.Respond(allow); err != nil {
							t.Fatal(err)
						}
						time.Sleep(5 * time.Minute)
					}
					synctest.Wait()
					if writes != 3 {
						t.Fatalf("writes=%d", writes)
					}
					select {
					case <-a.Retired():
						if end == "respond" {
							t.Fatal("answer lost to timeout")
						}
					default:
						if end != "respond" {
							t.Fatal("obsolete approval active")
						}
					}
					request("thread-1", s.currentTurn)
					next := (<-s.events).Permission
					if a.Respond(allow) == nil || next.Respond(allow) != nil || writes != 4 {
						t.Fatal("stale click claimed a reused id")
					}
				})
			})
		}
	}
}

func TestNativeInputEarlyFrames(t *testing.T) {
	for _, before := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			s := idleRPC(t)
			s.threadID.Store("")
			r, w := io.Pipe()
			defer w.Close()
			s.wg.Add(1)
			go s.readLoop(r)
			s.stdin = &steerRPCWriter{write: func([]byte) {
				bind := `{"id":1,"result":{"thread":{"id":"thread-1"}}}` + "\n"
				frames := `{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"old"}}}
{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"old"}}}
`
				if before {
					io.WriteString(w, frames+bind)
				} else {
					io.WriteString(w, bind+frames)
				}
			}}
			if err := s.request("thread/resume", map[string]any{"threadId": "thread-1"}, &threadStartResponse{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if completed, _ := s.NativeTurnProgress(); completed != 1 {
				t.Fatal("lost early completion")
			}
			if _, err := s.ReserveInput(0); !errors.Is(err, errTurnBusy) {
				t.Fatalf("unacknowledged turn admitted %v", err)
			}
		})
	}
}

func TestNativeInputDeferredTargets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := idleRPC(t)
		var payloads []string
		s.stdin = &steerRPCWriter{write: func(b []byte) {
			var req struct {
				ID     int64
				Method string
			}
			if json.Unmarshal(b, &req) != nil || req.Method != "turn/start" {
				panic("attachment must use a separate start")
			}
			payloads = append(payloads, string(b))
			s.handleResponse(rpcResponseEnvelope{ID: req.ID, Result: json.RawMessage(fmt.Sprintf(`{"turn":{"id":"T%d"}}`, req.ID))})
		}}
		out := make(chan string, 3)
		targets := []*core.DeferredTarget{{}, {}}
		s.queueDeliveryMu.Lock()
		for i, dst := range targets {
			err := s.EnqueueMidTurn(core.DeferredMessage{Target: dst, AsGoal: true, Prompt: fmt.Sprintf("input-%d", i), MessageID: fmt.Sprint(i),
				Files:  []core.FileAttachment{{FileName: fmt.Sprintf("file%d.txt", i), Data: []byte{1}}},
				Images: []core.ImageAttachment{{MimeType: "image/png", Data: []byte{1}}}, Notify: deferredNotify(out)})
			if err != nil {
				t.Fatal(err)
			}
		}
		s.queueDeliveryMu.Unlock()
		for i, dst := range targets {
			synctest.Wait()
			if len(payloads) != i+1 || len(out) != 1 || <-out != core.DeferredSent {
				t.Fatalf("input %d batch=%v", i, payloads)
			}
			if body := payloads[i]; !strings.Contains(body, fmt.Sprintf("file%d.txt", i)) || !strings.Contains(body, "localImage") || strings.Contains(body, fmt.Sprintf("input-%d", 1-i)) {
				t.Fatalf("mixed or missing attachments: %s", body)
			}
			s.finishTurn(nil)
			synctest.Wait()
			if len(s.events) != 1 {
				t.Fatal("missing terminal event")
			}
			if ev := <-s.events; !ev.Done || ev.DeferredTarget != dst {
				t.Fatal("wrong deferred target")
			}
			if len(payloads) != i+1 {
				t.Fatal("next message sent before acknowledgement")
			}
			s.AcknowledgeNative(uint64(i + 1))
		}
		synctest.Wait()
		if s.PendingMidTurnMessages() != 0 {
			t.Fatal("deferred backlog remained")
		}
	})
}

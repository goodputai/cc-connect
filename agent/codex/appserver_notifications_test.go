package codex

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestAppServerSession_IgnoresSubagentLifecycleNotifications(t *testing.T) {
	s := &appServerSession{events: make(chan core.Event, 8)}
	s.threadID.Store("parent-thread")
	s.currentTurn = "parent-turn"

	s.handleNotification("turn/started", notificationProbe(t, map[string]any{
		"threadId": "child-thread",
		"turn":     map[string]any{"id": "child-turn", "status": "inProgress"},
	}))
	if got := appServerCurrentTurn(s); got != "parent-turn" {
		t.Fatalf("current turn = %q after child turn started, want parent-turn", got)
	}

	s.handleNotification("item/completed", notificationProbe(t, map[string]any{
		"threadId": "child-thread",
		"turnId":   "child-turn",
		"item":     map[string]any{"type": "agentMessage", "text": "child-only answer"},
	}))
	if got := appServerPendingMessages(s); len(got) != 0 {
		t.Fatalf("pending messages = %v after child item, want none", got)
	}

	s.handleNotification("turn/completed", notificationProbe(t, map[string]any{
		"threadId": "child-thread",
		"turn":     map[string]any{"id": "child-turn", "status": "completed"},
	}))
	s.handleNotification("thread/status/changed", notificationProbe(t, map[string]any{
		"threadId": "child-thread",
		"status":   map[string]any{"type": "idle"},
	}))
	if got := appServerCurrentTurn(s); got != "parent-turn" {
		t.Fatalf("current turn = %q after child completion, want parent-turn", got)
	}
	select {
	case event := <-s.events:
		t.Fatalf("child lifecycle emitted event %#v, want none", event)
	default:
	}

	s.handleNotification("item/completed", notificationProbe(t, map[string]any{
		"threadId": "parent-thread",
		"turnId":   "parent-turn",
		"item":     map[string]any{"type": "agentMessage", "text": "parent answer"},
	}))
	s.handleNotification("turn/completed", notificationProbe(t, map[string]any{
		"threadId": "parent-thread",
		"turn":     map[string]any{"id": "parent-turn", "status": "completed"},
	}))

	textEvent := <-s.events
	if textEvent.Type != core.EventText || textEvent.Content != "parent answer" {
		t.Fatalf("text event = %#v, want parent answer", textEvent)
	}
	resultEvent := <-s.events
	if resultEvent.Type != core.EventResult || !resultEvent.Done {
		t.Fatalf("result event = %#v, want completed parent result", resultEvent)
	}
}
func notificationProbe(t *testing.T, params any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(params)
	if err != nil {
		t.Fatalf("marshal notification: %v", err)
	}
	return raw
}
func appServerCurrentTurn(s *appServerSession) string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.currentTurn
}
func appServerPendingMessages(s *appServerSession) []string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return append([]string(nil), s.pendingMsgs...)
}

func TestAppServerSession_Ownership(t *testing.T) {
	s := &appServerSession{events: make(chan core.Event, 32), currentTurn: "main", pendingMsgs: []string{"parent"}, turnSequence: 5, goalObjective: "real", goalStatus: "active"}
	s.threadID.Store("p")
	s.queueWake = make(chan struct{}, 1)
	wakes := 0
	s.SetWorkStateCallback(func() { wakes++ })
	for _, ids := range [][2]string{{"child", "main"}, {"p", "old"}, {"", "main"}, {"p", ""}} {
		th, id := ids[0], ids[1]
		data := notificationProbe(t, map[string]any{"threadId": th, "turnId": id, "turn": map[string]any{"id": id, "status": "failed"}, "item": map[string]any{"type": "contextCompaction"}, "message": "not ours", "goal": map[string]any{"threadId": th, "objective": "foreign", "status": "complete"}})
		for _, m := range []string{"turn/started", "item/started", "error", "turn/completed"} {
			s.handleNotification(m, data)
		}
		if id != "" {
			s.handleNotification("thread/goal/updated", data)
		}
		s.handleNotification("item/completed", notificationProbe(t, map[string]any{"threadId": th, "turnId": id, "item": map[string]any{"type": "agentMessage", "text": "foreign"}}))
		s.handleNotification("thread/tokenUsage/updated", notificationProbe(t, map[string]any{"threadId": th, "turnId": id, "tokenUsage": map[string]any{"last": map[string]any{"totalTokens": 999}, "modelContextWindow": 1024}}))
	}
	s.handleNotification("thread/goal/updated", []byte(`{"threadId":"p","goal":{"threadId":"c","status":"complete"}}`))
	s.handleNotification("thread/goal/cleared", []byte(`{"threadId":"c"}`))
	s.handleNotification("turn/started", []byte(`{"threadId":"p","turn":{"id":"main"}}`))
	s.handleNotification("error", []byte(`{"threadId":"p","turnId":"main","willRetry":true,"error":{"message":"retrying"}}`))
	if s.currentTurn != "main" || s.turnSequence != 5 || s.turnUnsteerable || s.GetGoal().Objective != "real" || s.GetContextUsage() != nil || len(s.events) != 0 || wakes != 0 || len(s.queueWake) != 0 {
		t.Fatalf("unrelated notifications mutated state, turn=%q wakes=%d events=%d", s.currentTurn, wakes, len(s.events))
	}
	s.handleNotification("turn/completed", []byte(`{"threadId":"p","turn":{"id":"main","status":"completed"}}`))
	s.handleNotification("turn/started", []byte(`{"threadId":"p","turn":{"id":"main"}}`))
	s.handleNotification("thread/goal/updated", []byte(`{"threadId":"p","turnId":"main","goal":{"threadId":"p","status":"complete"}}`))
	s.handleNotification("item/completed", []byte(`{"threadId":"p","turnId":"main","item":{"type":"agentMessage","text":"late"}}`))
	ev := drainEvents(s)
	if len(ev) != 2 || ev[0].Content != "parent" || !ev[1].Done || s.currentTurn != "" || len(s.pendingMsgs) != 0 || s.turnCompletions != 1 || s.GetGoal().Objective != "real" || wakes != 1 || len(s.queueWake) != 1 {
		t.Fatalf("wrong ownership: %#v", ev)
	}
}

func TestAppServerSession_ResponseOrder(t *testing.T) {
	for _, order := range []string{"start-first", "response-first", "complete-first", "conflict"} {
		t.Run(order, func(t *testing.T) {
			s := &appServerSession{events: make(chan core.Event, 8)}
			s.threadID.Store("p")
			s.alive.Store(true)
			s.stdin = &steerRPCWriter{write: func(b []byte) {
				var req struct {
					ID int64 `json:"id"`
				}
				_ = json.Unmarshal(b, &req)
				reply := func() {
					s.handleResponse(rpcResponseEnvelope{ID: req.ID, Result: json.RawMessage(`{"turn":{"id":"t"}}`)})
				}
				if order == "conflict" {
					s.handleNotification("turn/started", []byte(`{"threadId":"p","turn":{"id":"native"}}`))
					reply()
					return
				}
				if order == "response-first" {
					reply()
				}
				s.handleNotification("turn/started", []byte(`{"threadId":"p","turn":{"id":"t"}}`))
				s.handleNotification("item/completed", []byte(`{"threadId":"p","turnId":"t","item":{"type":"agentMessage","text":"answer"}}`))
				if order == "start-first" {
					reply()
				}
				s.handleNotification("turn/completed", []byte(`{"threadId":"p","turn":{"id":"t","status":"completed"}}`))
				if order == "complete-first" {
					reply()
				}
			}}
			err := s.Send("hello", "id", nil, nil)
			if order == "conflict" {
				if err == nil || appServerCurrentTurn(s) != "native" {
					t.Fatalf("conflicting turn: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			ev := drainEvents(s)
			if len(ev) != 2 || ev[0].Content != "answer" || !ev[1].Done || s.currentTurn != "" || s.turnSequence != 1 || s.turnCompletions != 1 {
				t.Fatalf("turn=%q sequence=%d events=%+v", s.currentTurn, s.turnSequence, ev)
			}
		})
	}
}

func TestAppServerSession_UnknownStartTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := &appServerSession{ctx: ctx, cancel: cancel, events: make(chan core.Event, 4), stdin: &steerRPCWriter{write: func([]byte) {}}}
		s.alive.Store(true)
		s.threadID.Store("p")
		err := s.requestWithTimeout("turn/start", nil, nil, time.Second)
		s.handleResponse(rpcResponseEnvelope{ID: int64(1), Result: json.RawMessage(`{"turn":{"id":"late"}}`)})
		s.handleNotification("turn/started", []byte(`{"threadId":"p","turn":{"id":"late"}}`))
		if err == nil || s.Alive() || len(s.pending) != 0 || s.currentTurn != "" {
			t.Fatalf("late start: %v current=%s", err, s.currentTurn)
		}
	})
}

func TestAppServerSession_TerminalBackpressure(t *testing.T) {
	for _, tc := range []struct {
		name, turn string
		fail       bool
	}{
		{"interrupted", `{"id":"t","status":"interrupted"}`, false},
		{"interrupted-error", `{"id":"t","status":"interrupted","error":{"message":"fault"}}`, true},
		{"failed-no-details", `{"id":"t","status":"failed"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				s := &appServerSession{ctx: ctx, cancel: cancel, events: make(chan core.Event, 1), currentTurn: "t", pendingMsgs: []string{"text"}}
				defer s.Close()
				s.threadID.Store("p")
				s.emit(core.Event{Type: core.EventThinking})
				for range 2 {
					s.handleNotification("turn/completed", []byte(`{"threadId":"p","turn":`+tc.turn+`}`))
				}
				synctest.Wait()
				s.abortTransport()
				if ev := <-s.events; ev.Type != core.EventThinking {
					t.Fatal(ev)
				}
				if !tc.fail {
					if ev := <-s.events; ev.Type != core.EventText || ev.Content != "text" {
						t.Fatal(ev)
					}
				}
				last := <-s.events
				synctest.Wait()
				if !last.Done || tc.fail != (last.Type == core.EventError) || tc.fail != (last.Error != nil) || !tc.fail && last.Type != core.EventResult || s.turnCompletions != 1 || len(s.events) != 0 {
					t.Fatalf("terminal=%+v", last)
				}
			})
		})
	}
}

func TestAppServerSession_OverflowClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		s := &appServerSession{ctx: ctx, cancel: cancel, events: make(chan core.Event)}
		s.emit(core.Event{Type: core.EventResult, Done: true})
		synctest.Wait()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s.emit(core.Event{Type: core.EventGoal})
		if _, ok := <-s.events; ok {
			t.Fatal("delivery outlived Close")
		}
	})
}

func TestDeferredQueue_AttachmentWaitsDuringNativeSuccessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, r := newDeferredRPC(t)
		out := make(chan string, 1)
		s.queueWake = make(chan struct{}, 1) // manually drive the worker at the precise boundary
		if err := s.EnqueueMidTurn(core.DeferredMessage{Prompt: "note", MessageID: "file", Files: []core.FileAttachment{{FileName: "x", Data: []byte("x")}}, Notify: deferredNotify(out)}); err != nil {
			t.Fatal(err)
		}
		s.completeTurn()
		startDeferredTurn(s, "next")
		s.deliverDeferredHead()
		if methods, _ := r.snapshot(); len(methods) != 0 || s.PendingMidTurnMessages() != 1 {
			t.Fatalf("stole native turn: %v", methods)
		}
		s.completeTurn()
		s.deliverDeferredHead()
		awaitDeferred(t, out, core.DeferredSent)
	})
}

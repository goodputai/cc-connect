package codex

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func parentSession() *appServerSession {
	s := &appServerSession{events: make(chan core.Event, 32)}
	s.threadID.Store("parent")
	s.alive.Store(true)
	return s
}

const (
	parentStart   = `{"threadId":"parent","turn":{"id":"p1"}}`
	parentText    = `{"threadId":"parent","turnId":"p1","item":{"type":"agentMessage","text":"PARENT_DONE"}}`
	parentEnd     = `{"threadId":"parent","turn":{"id":"p1","status":"completed"}}`
	parentReceipt = `{"turn":{"id":"p1"}}`
)

func checkParentAnswer(t *testing.T, s *appServerSession) {
	t.Helper()
	ev := drainEvents(s)
	if len(ev) != 2 || ev[0].Type != core.EventText || ev[0].Content != "PARENT_DONE" ||
		ev[1].Type != core.EventResult || !ev[1].Done || ev[1].SessionID != "parent" {
		t.Fatalf("expected only one parent answer followed by Done, got %+v", ev)
	}
}

func TestNotifyParentChildCannotEndTurn(t *testing.T) {
	s := parentSession()
	s.handleNotification("turn/started", []byte(parentStart))
	s.goalObjective, s.goalStatus = "original", "active"
	s.storeContextUsage(&core.ContextUsage{TotalTokens: 77})
	s.queueWake = make(chan struct{}, 1)
	wakes := 0
	s.SetWorkStateCallback(func() { wakes++ })
	for _, n := range []struct{ method, params string }{
		{"turn/started", `{"threadId":"child","turn":{"id":"c1"}}`},
		{"turn/started", `{"threadId":"parent","turn":{"id":"other"}}`},
		{"turn/completed", `{"threadId":"child","turn":{"id":"c1","status":"interrupted"}}`},
		{"turn/completed", `{"threadId":"child","turn":{"id":"p1"}}`},
		{"turn/completed", `{"threadId":"parent","turn":{"id":"other"}}`},
		{"turn/completed", `{"turn":{"id":"p1"}}`},
		{"turn/completed", `{"threadId":"parent","turn":{}}`},
		{"thread/status/changed", `{"threadId":"parent","status":{"type":"idle"}}`},
		{"thread/status/changed", `{"threadId":"child","status":{"type":"idle"}}`},
		{"item/started", `{"threadId":"child","turnId":"p1","item":{"type":"contextCompaction"}}`},
		{"item/started", `{"threadId":"parent","turnId":"other","item":{"type":"commandExecution","command":"wrong"}}`},
		{"item/completed", `{"threadId":"child","turnId":"c1","item":{"type":"agentMessage","text":"CHILD_PRIVATE"}}`},
		{"item/completed", `{"threadId":"parent","item":{"type":"agentMessage","text":"MISSING"}}`},
		{"item/completed", `{"threadId":"parent","turnId":"other","item":{"type":"agentMessage","text":"STALE"}}`},
		{"thread/goal/updated", `{"threadId":"child","goal":{"objective":"other","status":"complete"}}`},
		{"thread/goal/updated", `{"threadId":"parent","goal":{"threadId":"child","objective":"other","status":"complete"}}`},
		{"thread/goal/updated", `{"threadId":"parent","turnId":"other","goal":{"objective":"other","status":"complete"}}`},
		{"thread/goal/cleared", `{"threadId":"child"}`},
		{"thread/tokenUsage/updated", `{"threadId":"child","turnId":"p1"}`},
		{"error", `{"threadId":"child","turnId":"p1","message":"wrong"}`},
		{"error", `{"threadId":"parent","turnId":"p1","willRetry":true,"message":"retry"}`},
	} {
		s.handleNotification(n.method, []byte(n.params))
		if s.currentTurn != "p1" || s.turnUnsteerable || s.turnSequence != 1 || len(s.pendingMsgs) != 0 ||
			s.turnCompletions != 0 || len(s.events) != 0 || len(s.queueWake) != 0 || wakes != 0 ||
			s.GetGoal().Objective != "original" || s.GetContextUsage() == nil || s.GetContextUsage().TotalTokens != 77 {
			t.Fatalf("foreign event changed parent state: %s %s", n.method, n.params)
		}
	}
	s.handleNotification("item/completed", []byte(parentText))
	s.handleNotification("turn/started", []byte(parentStart))
	s.handleNotification("turn/completed", []byte(parentEnd))
	s.handleNotification("turn/started", []byte(parentStart))
	s.handleNotification("turn/completed", []byte(parentEnd))
	checkParentAnswer(t, s)
	if s.currentTurn != "" || s.turnCompletions != 1 || s.turnSequence != 1 || wakes != 1 {
		t.Fatalf("duplicate completion: turn=%q starts=%d ends=%d callbacks=%d", s.currentTurn, s.turnSequence, s.turnCompletions, wakes)
	}
}

func TestNotifyParentResponseOrder(t *testing.T) {
	for _, order := range []string{"response-only", "response-first", "text-first", "successor-first", "conflict"} {
		t.Run(order, func(t *testing.T) {
			s := parentSession()
			processed := make(chan struct{})
			s.stdin = &steerRPCWriter{write: func([]byte) {
				defer close(processed)
				reply := func() { s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(parentReceipt)}) }
				successor := func() { s.handleNotification("turn/started", []byte(`{"threadId":"parent","turn":{"id":"g"}}`)) }
				if order == "conflict" {
					successor()
					reply()
					return
				}
				if strings.HasPrefix(order, "response-") {
					reply()
				}
				if order != "response-only" {
					s.handleNotification("turn/started", []byte(parentStart))
				}
				s.handleNotification("item/completed", []byte(parentText))
				if order == "text-first" {
					reply()
				}
				s.handleNotification("turn/completed", []byte(parentEnd))
				if order == "successor-first" {
					successor()
					reply()
				}
			}}
			err := s.Send("hello", "msg", nil, nil)
			<-processed
			if order == "conflict" {
				if err == nil || s.currentTurn != "g" || len(s.events) != 0 {
					t.Fatalf("conflict: %v, turn=%q", err, s.currentTurn)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			checkParentAnswer(t, s)
			want, seq := "", uint64(1)
			if order == "successor-first" {
				want, seq = "g", 2
			}
			if s.currentTurn != want || s.turnSequence != seq || s.turnCompletions != 1 {
				t.Fatalf("turn=%q starts=%d ends=%d", s.currentTurn, s.turnSequence, s.turnCompletions)
			}
		})
	}
}

func TestNotifyParentReceiptBeforeWriteReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := parentSession()
		s.ctx, s.cancel = context.WithCancel(context.Background())
		defer s.cancel()
		reader, peer := io.Pipe()
		defer peer.Close()
		defer reader.Close()
		s.wg.Add(1)
		go s.readLoop(reader)
		started, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		s.stdin = &steerRPCWriter{write: func([]byte) { close(started); <-release }}
		result := make(chan error, 1)
		go func() { result <- s.requestWithTimeout("turn/start", nil, nil, time.Second) }()
		<-started
		write := func(lines string) {
			t.Helper()
			if _, err := io.WriteString(peer, lines+"\n"); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		write(`{"id":1.5,"result":{"turn":{"id":"other"}}}`)
		if len(result) != 0 || s.currentTurn != "" {
			t.Fatal("fractional response claimed the request")
		}
		write(`{"id":1,"result":` + parentReceipt + `}`)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if !s.Alive() || len(result) != 1 {
			t.Fatal("committed receipt lost to write timeout")
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		write(`{"method":"item/completed","params":` + parentText + `}`)
		write(`{"method":"turn/completed","params":` + parentEnd + `}`)
		checkParentAnswer(t, s)
	})
}

func TestNotifyParentWithdrawnRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := parentSession()
		s.stdin = &steerRPCWriter{write: func([]byte) {}}
		if err := s.requestWithTimeout("turn/start", nil, nil, time.Second); err == nil {
			t.Fatal("missing timeout")
		}
		s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(parentReceipt)})
		if s.currentTurn != "" || len(s.pending) != 0 || !s.Alive() {
			t.Fatal("late response changed state")
		}
	})
}
func TestNotifyParentReadFailureReleasesWriters(t *testing.T) {
	for _, mode := range []string{"eof", "read-error"} {
		t.Run(mode, func(t *testing.T) {
			s := parentSession()
			s.ctx, s.cancel = context.WithCancel(context.Background())
			defer s.cancel()
			in := newBlockingWriteCloser()
			defer in.Close()
			s.stdin = in
			results := make(chan error, 2)
			for _, method := range []string{"thread/goal/get", "account/rateLimits/read"} {
				go func() {
					results <- s.requestWithTimeout(method, nil, nil, 10*time.Second)
				}()
			}
			deadline := time.After(2 * time.Second)
			select {
			case <-in.started:
			case <-deadline:
				t.Fatal("writer did not enter stdin.Write")
			}
			for {
				s.pendingMu.Lock()
				count := len(s.pending)
				s.pendingMu.Unlock()
				if count == 2 {
					break
				}
				select {
				case <-deadline:
					t.Fatal("second request not registered")
				case <-time.After(time.Millisecond):
				}
			}
			var peer io.Reader = strings.NewReader("")
			if mode == "read-error" {
				r, w := io.Pipe()
				defer r.Close()
				_ = w.CloseWithError(io.ErrUnexpectedEOF)
				peer = r
			}
			s.wg.Add(1)
			s.readLoop(peer)
			s.rejectPending(io.EOF) // waitLoop can also observe process exit
			for range 2 {
				select {
				case err := <-results:
					if err == nil {
						t.Fatal("accepted RPC after disconnect")
					}
				case <-deadline:
					t.Fatal("disconnect did not reject both pending calls")
				}
			}
			if !in.Closed() {
				t.Fatal("reader returned with stdin still blocked")
			}
			released := make(chan struct{})
			go func() {
				s.writeMu.Lock()
				s.writeMu.Unlock()
				close(released)
			}()
			select {
			case <-released:
			case <-deadline:
				t.Fatal("writer still holds writeMu")
			}
			s.pendingMu.Lock()
			defer s.pendingMu.Unlock()
			if len(s.pending) != 0 || s.Alive() {
				t.Fatal("stale pending calls after disconnect")
			}
		})
	}
}

func TestNotifyParentWriteAuthorization(t *testing.T) {
	for _, kind := range []string{"withdrawn", "expired", "canceled", "replaced"} {
		t.Run(kind, func(t *testing.T) {
			s := parentSession()
			s.ctx, s.cancel = context.WithCancel(context.Background())
			defer s.cancel()
			writes := 0
			s.stdin = &steerRPCWriter{write: func([]byte) { writes++ }}
			call := pendingRPC{method: "turn/start", deadline: time.Now().Add(time.Minute), reply: make(chan rpcResponseEnvelope, 1)}
			s.pending = map[int64]pendingRPC{1: call}
			switch kind {
			case "withdrawn":
				delete(s.pending, 1)
			case "expired":
				// Still registered, but time elapsed while waiting for writeMu.
				call.deadline = time.Now().Add(-time.Second)
				s.pending[1] = call
			case "canceled":
				s.cancel()
			case "replaced":
				other := call
				other.reply = make(chan rpcResponseEnvelope, 1)
				s.pending[1] = other
			}
			if err := s.writeRequest("stale", 1, call); err == nil || writes != 0 || !s.Alive() {
				t.Fatalf("invalid authorization: writes=%d error=%v", writes, err)
			}
		})
	}
}

func TestNotifyParentErrorReleasesTurnAndAllowsNextSend(t *testing.T) {
	s := parentSession()
	s.handleNotification("turn/started", []byte(parentStart))
	s.queueWake = make(chan struct{}, 1)
	wakes := 0
	s.SetWorkStateCallback(func() { wakes++ })
	s.handleNotification("item/completed", []byte(parentText))

	// Foreign thread error is ignored.
	s.handleNotification("error", []byte(`{"threadId":"child","turnId":"","message":"child boom"}`))
	if len(s.events) != 0 || s.currentTurn != "p1" {
		t.Fatalf("foreign thread error mutated parent: turn=%q events=%d", s.currentTurn, len(s.events))
	}

	// Parent non-retriable turn error emits EventError, clears currentTurn, and drops partial text.
	s.handleNotification("error", []byte(`{"threadId":"parent","turnId":"p1","willRetry":false,"message":"rate limit"}`))
	ev := drainEvents(s)
	if len(ev) != 1 || ev[0].Type != core.EventError || ev[0].Error == nil || ev[0].Error.Error() != "rate limit" {
		t.Fatalf("expected single EventError, got %+v", ev)
	}
	if s.currentTurn != "" || len(s.pendingMsgs) != 0 || len(s.queueWake) != 1 || wakes != 1 {
		t.Fatalf("turn not released after error: turn=%q pending=%d wake=%d callbacks=%d", s.currentTurn, len(s.pendingMsgs), len(s.queueWake), wakes)
	}

	// Late turn/completed for the failed turn must not leak an empty EventResult.
	s.handleNotification("turn/completed", []byte(parentEnd))
	if ev := drainEvents(s); len(ev) != 0 {
		t.Fatalf("late turn/completed after error leaked events: %+v", ev)
	}

	// Next Send on the same alive session succeeds without conflicting turn id.
	processed := make(chan struct{})
	s.stdin = &steerRPCWriter{write: func([]byte) {
		defer close(processed)
		s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"turn":{"id":"p2"}}`)})
	}}
	if err := s.Send("next", "msg", nil, nil); err != nil {
		t.Fatalf("next Send() after error failed: %v", err)
	}
	<-processed
	if s.currentTurn != "p2" {
		t.Fatalf("currentTurn = %q, want p2", s.currentTurn)
	}

	// Parent thread-level error (empty turnId) also emits EventError and releases the active turn.
	s.handleNotification("error", []byte(`{"threadId":"parent","message":"thread fatal"}`))
	ev = drainEvents(s)
	if len(ev) != 1 || ev[0].Type != core.EventError || ev[0].Error == nil || ev[0].Error.Error() != "thread fatal" {
		t.Fatalf("expected thread-level EventError, got %+v", ev)
	}
	if s.currentTurn != "" {
		t.Fatalf("currentTurn = %q, want empty after thread-level error", s.currentTurn)
	}
}

func TestNotifyParentForeignServerRequestsDoNotFlushParentText(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stdin := &lockedWriteCloser{}
	s := parentSession()
	s.ctx = ctx
	s.pendingApprovals = make(map[string]chan core.PermissionResult)
	s.stdin = stdin

	s.handleNotification("turn/started", []byte(parentStart))
	s.handleNotification("item/completed", []byte(parentText))

	cases := []struct {
		id     string
		method string
		params map[string]any
		check  string
	}{
		{
			id:     `"child-cmd"`,
			method: "item/commandExecution/requestApproval",
			params: map[string]any{"threadId": "child", "turnId": "c1", "command": "ls"},
			check:  `"decision":"decline"`,
		},
		{
			id:     `"child-perm"`,
			method: "item/permissions/requestApproval",
			params: map[string]any{"threadId": "child", "turnId": "c1", "permissions": map[string]any{"fs": "write"}},
			check:  `"permissions":{}`,
		},
		{
			id:     `"stale-rui"`,
			method: "item/tool/requestUserInput",
			params: map[string]any{
				"threadId": "parent",
				"turnId":   "other",
				"itemId":   "call-1",
				"questions": []any{
					map[string]any{"id": "q1", "question": "Pick?"},
				},
			},
			check: `"answers":{}`,
		},
	}

	for _, tc := range cases {
		stdin.mu.Lock()
		stdin.buf.Reset()
		stdin.mu.Unlock()

		s.handleServerRequest(serverRequestProbe(t, tc.id, tc.method, tc.params))
		line := waitForWrittenJSONLine(t, stdin)
		if !strings.Contains(line, tc.check) {
			t.Fatalf("%s decline response = %q, want substring %q", tc.method, line, tc.check)
		}
		if len(s.events) != 0 {
			t.Fatalf("%s emitted parent events: %+v", tc.method, drainEvents(s))
		}
		if len(s.pendingMsgs) != 1 || s.pendingMsgs[0] != "PARENT_DONE" {
			t.Fatalf("%s flushed parent pendingMsgs: %+v", tc.method, s.pendingMsgs)
		}
	}

	// Parent turn completion still emits full answer (not empty_response).
	s.handleNotification("turn/completed", []byte(parentEnd))
	checkParentAnswer(t, s)
}

func TestNotifyParentGoalUpdatedAfterTurnCompleted(t *testing.T) {
	s := parentSession()
	s.handleNotification("turn/started", []byte(parentStart))
	s.handleNotification("item/completed", []byte(parentText))
	s.handleNotification("turn/completed", []byte(parentEnd))
	checkParentAnswer(t, s)

	// Goal completion carrying the just-finished parent turnId must still be accepted.
	s.handleNotification("thread/goal/updated", []byte(`{"threadId":"parent","turnId":"p1","goal":{"objective":"ship","status":"complete"}}`))
	if got := s.GetGoal(); got.Status != "complete" || got.Objective != "ship" {
		t.Fatalf("post-completion goal update dropped: %+v", got)
	}

	// Unrelated turnId is still rejected when idle.
	s.handleNotification("thread/goal/updated", []byte(`{"threadId":"parent","turnId":"other","goal":{"objective":"bad","status":"active"}}`))
	if got := s.GetGoal(); got.Status != "complete" || got.Objective != "ship" {
		t.Fatalf("foreign turnId overwrote goal: %+v", got)
	}
}

func TestNotifyParentThreadStartResponseBindsThreadIDBeforeNotifications(t *testing.T) {
	s := &appServerSession{events: make(chan core.Event, 16), pending: make(map[int64]pendingRPC)}
	s.alive.Store(true)
	reply := make(chan rpcResponseEnvelope, 1)
	s.pending[1] = pendingRPC{method: "thread/start", reply: reply, deadline: time.Now().Add(time.Minute)}

	s.handleResponse(rpcResponseEnvelope{ID: 1, Result: json.RawMessage(`{"thread":{"id":"parent"}}`)})
	if got := s.CurrentSessionID(); got != "parent" {
		t.Fatalf("CurrentSessionID() = %q, want parent", got)
	}
	s.handleNotification("turn/started", []byte(parentStart))
	s.handleNotification("item/completed", []byte(parentText))
	s.handleNotification("turn/completed", []byte(parentEnd))
	checkParentAnswer(t, s)
}

func TestNotifyParentV2NestedErrorAndFailedTurnCompleted(t *testing.T) {
	t.Run("v2-nested-error-flushes-goal-notice-and-releases-turn", func(t *testing.T) {
		s := &appServerSession{
			events: make(chan core.Event, 16),
		}
		s.threadID.Store("parent")
		s.handleNotification("turn/started", json.RawMessage(`{"threadId":"parent","turn":{"id":"p1"}}`))
		s.handleNotification("thread/goal/updated", json.RawMessage(`{"threadId":"parent","turnId":"p1","goal":{"threadId":"parent","objective":"ship fix","status":"usageLimited","tokensUsed":42}}`))
		// Foreign v2 nested error must be ignored.
		s.handleNotification("error", json.RawMessage(`{"threadId":"child","turnId":"c1","willRetry":false,"error":{"message":"child rate limit"}}`))
		// Retriable parent v2 nested error must be ignored.
		s.handleNotification("error", json.RawMessage(`{"threadId":"parent","turnId":"p1","willRetry":true,"error":{"message":"transient"}}`))
		if s.currentTurn != "p1" || len(s.events) != 0 {
			t.Fatalf("unexpected state before terminal error: turn=%q events=%d", s.currentTurn, len(s.events))
		}
		// Terminal Codex v2 nested error must flush goal notice first, then emit EventError and release p1.
		s.handleNotification("error", json.RawMessage(`{"threadId":"parent","turnId":"p1","willRetry":false,"error":{"message":"usage limit reached","codexErrorInfo":"usageLimitExceeded"}}`))
		// Late failed turn/completed for p1 must be ignored (no duplicate EventError or empty EventResult).
		s.handleNotification("turn/completed", json.RawMessage(`{"threadId":"parent","turn":{"id":"p1","status":"failed","error":{"message":"usage limit reached"}}}`))

		if s.currentTurn != "" {
			t.Fatalf("currentTurn = %q, want empty after v2 nested error", s.currentTurn)
		}
		var evs []core.Event
		for len(s.events) > 0 {
			evs = append(evs, <-s.events)
		}
		if len(evs) != 2 {
			t.Fatalf("events = %#v, want [goal notice, EventError]", evs)
		}
		if evs[0].Type != core.EventGoal || !strings.Contains(evs[0].Content, "usage") {
			t.Fatalf("first event = %#v, want flushed goal notice before EventError", evs[0])
		}
		if evs[1].Type != core.EventError || evs[1].Error == nil || evs[1].Error.Error() != "usage limit reached" {
			t.Fatalf("second event = %#v, want EventError(usage limit reached)", evs[1])
		}
		// Subsequent turn starts cleanly without conflicting turn id.
		if started, conflict := s.beginTurn("p2"); !started || conflict {
			t.Fatalf("beginTurn(p2) = (%v, %v), want (true, false)", started, conflict)
		}
	})

	t.Run("turn-completed-failed-without-prior-error", func(t *testing.T) {
		s := &appServerSession{
			events: make(chan core.Event, 16),
		}
		s.threadID.Store("parent")
		s.handleNotification("turn/started", json.RawMessage(`{"threadId":"parent","turn":{"id":"p1"}}`))
		s.handleNotification("turn/completed", json.RawMessage(`{"threadId":"parent","turn":{"id":"p1","status":"failed","error":{"message":"turn aborted"}}}`))
		if s.currentTurn != "" {
			t.Fatalf("currentTurn = %q, want empty", s.currentTurn)
		}
		var evs []core.Event
		for len(s.events) > 0 {
			evs = append(evs, <-s.events)
		}
		if len(evs) != 1 || evs[0].Type != core.EventError || evs[0].Error == nil || evs[0].Error.Error() != "turn aborted" {
			t.Fatalf("events = %#v, want single EventError(turn aborted) without empty EventResult", evs)
		}
	})

	t.Run("stale-completed-turn-cannot-overwrite-later-goal", func(t *testing.T) {
		s := &appServerSession{
			events: make(chan core.Event, 16),
		}
		s.threadID.Store("parent")
		s.handleNotification("turn/started", json.RawMessage(`{"threadId":"parent","turn":{"id":"p1"}}`))
		s.handleNotification("turn/completed", json.RawMessage(`{"threadId":"parent","turn":{"id":"p1","status":"completed"}}`))
		s.handleNotification("turn/started", json.RawMessage(`{"threadId":"parent","turn":{"id":"p2"}}`))
		s.handleNotification("turn/completed", json.RawMessage(`{"threadId":"parent","turn":{"id":"p2","status":"completed"}}`))
		s.handleNotification("thread/goal/updated", json.RawMessage(`{"threadId":"parent","turnId":"p2","goal":{"threadId":"parent","objective":"latest","status":"complete","tokensUsed":20}}`))
		s.handleNotification("thread/goal/updated", json.RawMessage(`{"threadId":"parent","turnId":"p1","goal":{"threadId":"parent","objective":"stale","status":"active","tokensUsed":5}}`))
		s.goalMu.Lock()
		gotObj, gotStatus := s.goalObjective, s.goalStatus
		s.goalMu.Unlock()
		if gotObj != "latest" || gotStatus != "complete" {
			t.Fatalf("stale p1 goal overwrote p2: objective=%q status=%q", gotObj, gotStatus)
		}
	})
}

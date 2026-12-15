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

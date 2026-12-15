package core

import (
	"testing"
	"time"
)

func TestGoalClearAfterAcceptance(t *testing.T) {
	for _, cold := range []bool{true, false} {
		name := "warm"
		if cold {
			name = "cold"
		}
		t.Run(name, func(t *testing.T) {
			e, p, as, key := newGoalEngine(t)
			e.SetGoalModeAlways(true)
			if cold {
				e.interactiveMu.Lock()
				delete(e.interactiveStates, key)
				e.interactiveMu.Unlock()
				e.sessions.GetOrCreateActive(key).SetAgentSessionID("", "test")
			}
			accepted, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			go func() {
				defer close(done)
				e.ReceiveMessage(p, &Message{SessionKey: key, Platform: "test", UserID: "u", MessageID: "first", Content: "old objective", ReplyCtx: "r", OnAccepted: func() { close(accepted); <-release }})
			}()
			select {
			case <-accepted:
			case <-time.After(2 * time.Second):
				close(release)
				t.Fatal("first goal not accepted")
			}
			sendText(e, p, key, "/goal clear")
			close(release)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("goal did not resolve")
			}
			if info, _, sets := as.state(); sets != 0 || info.Active() {
				t.Fatalf("old objective sent after clear: sets=%d, info=%+v", sets, info)
			}
			waitFor(t, func() bool { return !e.sessions.GetOrCreateActive(key).Busy() }, 2*time.Second)
			sendText(e, p, key, "new objective")
			if info, _, sets := as.state(); sets != 1 || info.Objective != "new objective" {
				t.Fatalf("new objective lost: %+v, sets=%d", info, sets)
			}
			as.events <- Event{Type: EventResult, Done: true}
		})
	}
}

func TestGoalClearAtDeferredTransfer(t *testing.T) {
	for _, clearFirst := range []bool{false, true} {
		t.Run(map[bool]string{true: "clear_first", false: "queue_first"}[clearFirst], func(t *testing.T) {
			e, p, as, key := deferredFixture(t, true, false)
			state := e.interactiveStates[key]
			as.mu.Lock()
			as.info = GoalInfo{}
			as.running = false
			as.mu.Unlock()
			q := queuedMessage{goalObjective: true, goalAuto: true, content: "retired", msgSessionKey: key, platform: p, replyCtx: "old", goalStamp: state.stampGoalLocked(key, nil, nil), goalSeq: state.goalSeq}
			clear := func() { sendText(e, p, key, "/goal clear") }
			enter, release := make(chan struct{}), make(chan struct{})
			if clearFirst {
				clear()
			} else {
				as.beforeEnqueue = func(DeferredMessage) { close(enter); <-release }
			}
			result := make(chan error, 1)
			go func() { result <- e.sendQueuedGoal(state, as, q.goalSeq, q.content, p, q.replyCtx, q) }()
			if !clearFirst {
				select {
				case <-enter:
				case <-time.After(time.Second):
					t.Fatal("not queued")
				}
				done := make(chan struct{})
				go func() { clear(); close(done) }()
				if state.goalControlMu.TryLock() {
					state.goalControlMu.Unlock()
					close(release)
					t.Fatal("unguarded enqueue")
				}
				close(release)
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatal("clear blocked")
				}
			}
			if err := <-result; (clearFirst && err != errGoalCanceled) || (!clearFirst && err != nil) {
				t.Fatal(err)
			}
			if as.PendingMidTurnMessages() != 0 {
				t.Fatal("old objective survived clear")
			}
		})
	}
}

package core

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type compactRaceBackend struct {
	*queuingAgentSession
	checking, release chan struct{}
	entered           atomic.Bool
	closed            atomic.Bool
}

func (b *compactRaceBackend) Alive() bool {
	if b.entered.CompareAndSwap(false, true) {
		close(b.checking)
		<-b.release
	}
	return !b.closed.Load()
}

func (b *compactRaceBackend) Close() error {
	b.closed.Store(true)
	return b.queuingAgentSession.Close()
}

func TestR2ManualCompactInterleavesWithIdleReap(t *testing.T) {
	for _, reapFirst := range []bool{false, true} {
		name := "compact claims first"
		if reapFirst {
			name = "idle reaps first"
		}
		t.Run(name, func(t *testing.T) {
			p := &stubPlatformEngine{n: "test"}
			e := NewEngine("test", &stubCompressorAgent{cmd: "/compact"}, []Platform{p}, "", LangEnglish)
			t.Cleanup(e.cancel)
			backend := &compactRaceBackend{
				queuingAgentSession: newQueuingSession("compact-idle-race"),
				checking:            make(chan struct{}), release: make(chan struct{}),
			}
			const key = "test:compact-idle"
			const token = 42
			idleCtx, idleCancel := context.WithCancel(context.Background())
			defer idleCancel()
			state := &interactiveState{agentSession: backend, platform: p, replyCtx: "ctx",
				agentSessionIdleCancel: idleCancel, agentSessionIdleToken: token}
			e.interactiveStates[key] = state
			session := e.sessions.GetOrCreateActive(key)
			msg := &Message{SessionKey: key, Content: "/compact", ReplyCtx: "ctx"}
			reap := func() { e.cleanupInteractiveStateForIdleToken(key, state, token, time.Second) }
			if reapFirst {
				close(backend.release)
				reap()
				e.cmdCompress(p, msg)
				if session.Busy() || !backend.closed.Load() ||
					!strings.Contains(strings.Join(p.getSent(), "\n"), e.i18n.T(MsgCompressNoSession)) {
					t.Fatal("compact did not safely release the logical lock after idle won")
				}
				return
			}

			commandDone := make(chan struct{})
			go func() {
				defer close(commandDone)
				e.cmdCompress(p, msg)
			}()
			select {
			case <-backend.checking:
			case <-time.After(3 * time.Second):
				close(backend.release)
				t.Fatal("compact did not reach backend liveness validation")
			}
			// At the review's interleaving point, the idle callback must be
			// excluded by the same lock that guards its token.
			if state.mu.TryLock() {
				state.mu.Unlock()
				reap()
				close(backend.release)
				<-commandDone
				t.Fatal("idle reaped the backend during compact's unlocked liveness check")
			}
			reaped := make(chan struct{})
			go func() {
				reap()
				close(reaped)
			}()
			close(backend.release)
			select {
			case <-reaped:
			case <-time.After(3 * time.Second):
				t.Fatal("idle callback did not release")
			}
			select {
			case <-commandDone:
			case <-time.After(3 * time.Second):
				t.Fatal("compact command did not return")
			}
			if backend.closed.Load() || idleCtx.Err() == nil {
				t.Fatal("compact claim did not retire the idle callback")
			}
			tfWait(t, func() bool {
				backend.sendMu.Lock()
				defer backend.sendMu.Unlock()
				return len(backend.sendCalls) == 1 && backend.sendCalls[0] == "/compact"
			})
			backend.events <- Event{Type: EventResult, Done: true}
			tfWait(t, func() bool { return !session.Busy() })
			e.cleanupInteractiveState(key, state)
			if !backend.closed.Load() {
				t.Fatal("claimed backend was leaked")
			}
		})
	}
}

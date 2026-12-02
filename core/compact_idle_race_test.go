package core

import (
	"context"
	"path/filepath"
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
			session := e.sessions.GetOrCreateActive(key)
			session.SetAgentSessionID(backend.CurrentSessionID(), e.agent.Name())
			state := &interactiveState{agentSession: backend, platform: p, replyCtx: "ctx", logicalSessionID: session.ID,
				agentSessionIdleCancel: idleCancel, agentSessionIdleToken: token}
			e.interactiveStates[key] = state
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

type compactTestAgent struct {
	stubCompressorAgent
	backend AgentSession
	resume  chan string
}

func (a *compactTestAgent) StartSession(_ context.Context, id string) (AgentSession, error) {
	if a.resume != nil {
		a.resume <- id
	}
	return a.backend, nil
}

type autoCompactReservationBackend struct {
	*queuingAgentSession
	session          *Session
	armed, successor atomic.Bool
}

func (b *autoCompactReservationBackend) reserveSuccessor() {
	if b.armed.Load() && !b.successor.Load() && b.session.TryLock() {
		b.session.setQueueTurn(time.Now(), "user", "successor", time.Minute)
		b.successor.Store(true)
	}
}

func (b *autoCompactReservationBackend) Alive() bool {
	// If the original turn released ownership inside auto compact, reserve
	// the next turn just as the original turn enters its outer handoff.
	b.reserveSuccessor()
	return b.queuingAgentSession.Alive()
}

func TestR3AutoCompactKeepsSuccessorReservation(t *testing.T) {
	p := &stubPlatformEngine{n: "test"}
	backend := &autoCompactReservationBackend{queuingAgentSession: newQueuingSession("auto-compact")}
	a := &compactTestAgent{stubCompressorAgent: stubCompressorAgent{cmd: "/compact"}, backend: backend}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	t.Cleanup(e.cancel)
	e.SetAutoCompressConfig(true, 100, 0)
	const key = "test:chat:auto-compact"
	session := e.sessions.GetOrCreateActive(key)
	backend.session = session
	if !session.TryLock() {
		t.Fatal("could not reserve the original turn")
	}
	done := make(chan error, 1)
	go func() {
		done <- e.processInteractiveMessageWith(p, &Message{SessionKey: key, Content: "first turn", ReplyCtx: "ctx"},
			session, a, e.sessions, key, "", key)
	}()
	waitCompactSend(t, backend.queuingAgentSession, 1, "first turn")
	backend.events <- Event{Type: EventResult, Done: true, Content: "finished", ContextUsage: &ContextUsage{UsedTokens: 500}}
	waitCompactSend(t, backend.queuingAgentSession, 2, "/compact")
	backend.armed.Store(true)
	backend.events <- Event{Type: EventResult, Done: true}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("original turn did not finish")
	}
	// With an intact handoff, the successor is admitted after the old turn.
	backend.reserveSuccessor()
	if !backend.successor.Load() {
		t.Fatal("original turn did not release its logical reservation")
	}
	session.mu.Lock()
	busy, item := session.busy, session.queueItemID
	session.mu.Unlock()
	if !busy || item != "successor" {
		t.Fatalf("the original turn unlocked a reservation already acquired by the successor: busy=%t item=%q", busy, item)
	}
	session.Unlock()
	e.cleanupInteractiveState(key)
}

func waitCompactSend(t *testing.T, backend *queuingAgentSession, count int, want string) {
	t.Helper()
	tfWait(t, func() bool {
		backend.sendMu.Lock()
		defer backend.sendMu.Unlock()
		return len(backend.sendCalls) == count && strings.Contains(backend.sendCalls[count-1], want)
	})
}

func TestR3CompactResumePreservesWorkspacePath(t *testing.T) {
	for _, name := range []string{"single", "multi"} {
		t.Run(name, func(t *testing.T) {
			const key, savedID = "test:chat:compact-resume", "saved-agent-id"
			p := &stubPlatformEngine{n: "test"}
			backend := newQueuingSession(savedID)
			a := &compactTestAgent{
				stubCompressorAgent: stubCompressorAgent{cmd: "/compact"},
				backend:             backend, resume: make(chan string, 1),
			}
			dir := t.TempDir()
			e := NewEngine("test", a, []Platform{p}, filepath.Join(dir, "sessions.json"), LangEnglish)
			t.Cleanup(e.cancel)
			msg := &Message{Platform: "test", SessionKey: key, ChannelKey: "chat", Content: "/compact", ReplyCtx: "ctx"}
			sessions, interactiveKey, workspaceDir := e.sessions, key, ""
			if name == "multi" {
				e.SetMultiWorkspace(dir, filepath.Join(dir, "bindings.json"))
				workspaceDir = normalizeWorkspacePath(dir)
				e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", workspaceDir)
				runtime := e.workspacePool.GetOrCreate(workspaceDir)
				sessions = NewSessionManager(filepath.Join(dir, "workspace-sessions.json"))
				runtime.agent, runtime.sessions = a, sessions
				interactiveKey = workspaceDir + ":" + key
			}
			session := sessions.GetOrCreateActive(key)
			session.SetAgentSessionID(savedID, a.Name())
			e.interactiveStates[interactiveKey] = &interactiveState{toolLimitStopped: true, logicalSessionID: session.ID, workspaceDir: workspaceDir}

			e.cmdCompress(p, msg)
			select {
			case id := <-a.resume:
				if id != savedID {
					t.Fatalf("resumed agent ID = %q, want %q", id, savedID)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("compact did not resume the agent")
			}
			waitCompactSend(t, backend, 1, "/compact")
			backend.events <- Event{Type: EventResult, Done: true}
			tfWait(t, func() bool { return !session.Busy() })
			e.interactiveMu.Lock()
			state := e.interactiveStates[interactiveKey]
			e.interactiveMu.Unlock()
			if state == nil {
				t.Fatal("resumed backend is missing at the resolved key")
			}
			state.mu.Lock()
			got := state.workspaceDir
			state.mu.Unlock()
			if got != workspaceDir {
				t.Fatalf("resumed workspaceDir = %q, want %q", got, workspaceDir)
			}
			e.cleanupInteractiveState(interactiveKey, state)
		})
	}
}

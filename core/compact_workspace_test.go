package core

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type workspaceCompactAgent struct {
	stubCompressorAgent
	dir              string
	initial, resumed *queuingAgentSession
	fresh            []*queuingAgentSession
	starts           chan string
}

func (a *workspaceCompactAgent) GetWorkDir() string    { return a.dir }
func (a *workspaceCompactAgent) SetWorkDir(dir string) { a.dir = dir }

func (a *workspaceCompactAgent) StartSession(_ context.Context, id string) (AgentSession, error) {
	a.starts <- id
	if id == "" && len(a.fresh) != 0 {
		backend := a.fresh[0]
		a.fresh = a.fresh[1:]
		return backend, nil
	}
	if id == a.initial.CurrentSessionID() {
		return a.resumed, nil
	}
	return nil, fmt.Errorf("unexpected resume ID %q", id)
}

func (a *workspaceCompactAgent) ListSessions(_ context.Context) ([]AgentSessionInfo, error) {
	return []AgentSessionInfo{{ID: a.initial.CurrentSessionID(), Summary: "first workspace conversation"}}, nil
}

func installCompactWorkspace(e *Engine, dir string) (*workspaceCompactAgent, *SessionManager) {
	if e.workspacePool == nil {
		e.workspacePool = newWorkspacePool(DefaultWorkspaceIdleTimeout)
	}
	w := e.workspacePool.GetOrCreate(dir)
	a := &workspaceCompactAgent{
		stubCompressorAgent: stubCompressorAgent{cmd: "/compact"},
		dir:                 dir, initial: newQueuingSession("agent-original"), resumed: newQueuingSession("agent-original"),
		starts: make(chan string, 2),
	}
	sessions := NewSessionManager(filepath.Join(dir, "sessions.json"))
	a.fresh = []*queuingAgentSession{a.initial}
	w.agent, w.sessions = a, sessions
	return a, sessions
}

func readCompactStart(t *testing.T, agent *workspaceCompactAgent, want string) {
	t.Helper()
	select {
	case id := <-agent.starts:
		if id != want {
			t.Fatalf("agent started with ID %q, want %q", id, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("agent did not start with ID %q", want)
	}
}

func TestR4CompactUsesForegroundWorkspaceIdentity(t *testing.T) {
	cases := []struct {
		name   string
		forced bool
		multi  bool
		resume bool
	}{
		{"send-cwd-live", true, false, false},
		{"send-cwd-resume", true, true, true},
		{"channel-cd-live", false, true, false},
		{"channel-cd-resume", false, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const key = "test:workspace-channel:user"
			dir := t.TempDir()
			bound, effective := normalizeWorkspacePath(t.TempDir()), normalizeWorkspacePath(t.TempDir())
			p := &stubPlatformEngine{n: "test"}
			e := NewEngine("test", &stubCompressorAgent{cmd: "/compact"}, []Platform{p}, filepath.Join(dir, "root.json"), LangEnglish)
			t.Cleanup(e.cancel)
			e.SetAdminFrom("workspace-admin")

			msg := func(text string) *Message {
				return &Message{Platform: "test", ChannelKey: "workspace-channel", SessionKey: key, UserID: "workspace-admin", Content: text, ReplyCtx: "ctx"}
			}
			if tc.multi {
				e.SetMultiWorkspace(dir, filepath.Join(dir, "bindings.json"))
				e.SetProjectStateStore(NewProjectStateStore(filepath.Join(dir, "state.json")))
				channel := workspaceChannelKey("test", "workspace-channel")
				e.workspaceBindings.Bind("project:test", channel, "workspace-channel", bound)
				installCompactWorkspace(e, bound)
			}
			agent, sessions := installCompactWorkspace(e, effective)
			if tc.forced {
				// This is the binding written by the send --cwd entry point.
				e.bindSendWorkDir(key, effective)
			} else {
				e.ReceiveMessage(p, msg("/cd "+effective))
				if got := e.projectState.WorkspaceDirOverride(bound + ":" + key); got != effective {
					t.Fatalf("channel /cd stored %q, want %q. Replies: %v", got, effective, p.getSent())
				}
			}
			if tc.resume {
				e.SetMaxToolStepsPerTurn(1)
			}
			// Keep the initial backend alive until the test has invoked the
			// real compact command. Check that it replaces this timer below.
			e.SetAgentSessionIdleTimeout(time.Minute)
			e.ReceiveMessage(p, msg("run in effective workspace"))
			readCompactStart(t, agent, "")
			waitCompactSend(t, agent.initial, 1, "run in effective workspace")

			if tc.resume {
				for range 2 {
					agent.initial.events <- Event{Type: EventToolUse, ToolName: "test-tool"}
				}
				waitCompactClosed(t, agent.initial)
			} else {
				agent.initial.events <- Event{Type: EventResult, Done: true, Content: "ready"}
			}
			session := sessions.GetOrCreateActive(key)
			root := e.sessions.GetOrCreateActive(key)
			tfWait(t, func() bool { return !session.Busy() })
			savedID := session.GetAgentSessionID()
			if savedID != agent.initial.CurrentSessionID() {
				t.Fatalf("foreground saved agent ID = %q, want %q", savedID, agent.initial.CurrentSessionID())
			}
			stateKey := effective + ":" + key
			e.interactiveMu.Lock()
			previous := e.interactiveStates[stateKey]
			e.interactiveMu.Unlock()
			if previous == nil {
				t.Fatal("foreground did not start at the effective workspace key")
			}
			previous.mu.Lock()
			oldTimer, stopped := previous.agentSessionIdleToken, previous.toolLimitStopped
			previous.mu.Unlock()
			if stopped != tc.resume || (!tc.resume && oldTimer == 0) {
				t.Fatalf("foreground stopped=%t timer=%d, resume=%t", stopped, oldTimer, tc.resume)
			}

			e.ReceiveMessage(p, msg("/compact"))
			if strings.Contains(strings.Join(p.getSent(), "\n"), e.i18n.T(MsgCompressNoSession)) {
				t.Fatal("compact could not find the foreground workspace session")
			}
			backend, sendCount := agent.initial, 2
			if tc.resume {
				readCompactStart(t, agent, savedID)
				backend, sendCount = agent.resumed, 1
			}
			waitCompactSend(t, backend, sendCount, "/compact")
			if !session.Busy() || root.Busy() {
				t.Fatalf("compact must own foreground lock only: workspace=%t root=%t", session.Busy(), root.Busy())
			}
			e.interactiveMu.Lock()
			current := e.interactiveStates[stateKey]
			e.interactiveMu.Unlock()
			if current == nil {
				t.Fatal("compact lost the foreground state")
			}
			if tc.resume && current == previous {
				t.Fatal("compact reused the stopped placeholder")
			}
			if !tc.resume && current != previous {
				t.Fatal("compact replaced the live foreground state")
			}
			current.mu.Lock()
			dir, active, timer := current.workspaceDir, current.agentSession, current.agentSessionIdleToken
			current.mu.Unlock()
			if dir != effective || active != backend || timer != 0 {
				t.Fatalf("compact did not claim the active workspace backend: dir=%q backend=%t timer=%d", dir, active == backend, timer)
			}

			e.SetAgentSessionIdleTimeout(200 * time.Millisecond)
			backend.events <- Event{Type: EventResult, Done: true}
			tfWait(t, func() bool { return !session.Busy() })
			waitCompactClosed(t, backend)
			if session.GetAgentSessionID() != savedID {
				t.Fatal("idle close lost the saved conversation ID")
			}
		})
	}
}

func waitCompactClosed(t *testing.T, backend *queuingAgentSession) {
	t.Helper()
	select {
	case <-backend.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("backend was not closed")
	}
}

func TestR4CompactDoesNotReuseReboundChannelState(t *testing.T) {
	const key = "test:workspace-channel:user"
	dir := t.TempDir()
	oldDir, newDir := normalizeWorkspacePath(t.TempDir()), normalizeWorkspacePath(t.TempDir())
	p := &stubPlatformEngine{n: "test"}
	e := NewEngine("test", &stubCompressorAgent{cmd: "/compact"}, []Platform{p}, filepath.Join(dir, "root.json"), LangEnglish)
	t.Cleanup(e.cancel)
	e.SetMultiWorkspace(dir, filepath.Join(dir, "bindings.json"))
	oldAgent, oldSessions := installCompactWorkspace(e, oldDir)
	installCompactWorkspace(e, newDir)
	channel := workspaceChannelKey("test", "workspace-channel")
	e.workspaceBindings.Bind("project:test", channel, "workspace-channel", oldDir)
	msg := func(content string) *Message {
		return &Message{Platform: "test", ChannelKey: "workspace-channel", SessionKey: key, Content: content, ReplyCtx: "ctx"}
	}
	e.ReceiveMessage(p, msg("start old workspace"))
	readCompactStart(t, oldAgent, "")
	waitCompactSend(t, oldAgent.initial, 1, "start old workspace")
	oldAgent.initial.events <- Event{Type: EventResult, Done: true, Content: "ready"}
	tfWait(t, func() bool { return !oldSessions.GetOrCreateActive(key).Busy() })
	t.Cleanup(func() { e.cleanupInteractiveState(oldDir + ":" + key) })

	e.workspaceBindings.Bind("project:test", channel, "workspace-channel", newDir)
	e.ReceiveMessage(p, msg("/compact"))
	if !strings.Contains(strings.Join(p.getSent(), "\n"), e.i18n.T(MsgCompressNoSession)) {
		t.Fatalf("rebound channel did not limit lookup to the current workspace: %v", p.getSent())
	}
	oldAgent.initial.sendMu.Lock()
	sent := len(oldAgent.initial.sendCalls)
	oldAgent.initial.sendMu.Unlock()
	if sent != 1 {
		t.Fatalf("old workspace got %d calls after rebinding, want 1", sent)
	}
}

func TestR5CompactAfterChannelCDAndNew(t *testing.T) {
	e, p, agent, sessions, key, stateKey, send := newCompactChannel(t)
	send("first workspace turn")
	first := finishCompactWorkspaceTurn(t, agent, agent.initial, sessions, key, "first workspace turn")

	send("/new fresh")
	fresh := sessions.GetOrCreateActive(key)
	if fresh == first || fresh.GetAgentSessionID() != "" {
		t.Fatalf("/new did not select an unbound logical session: id=%q agent=%q", fresh.ID, fresh.GetAgentSessionID())
	}

	assertCompactRejectsStaleBackend(t, e, p, stateKey, agent.initial, first, fresh, send)
}

func TestR5CompactAfterChannelCDAndSwitch(t *testing.T) {
	e, p, agent, sessions, key, stateKey, send := newCompactChannel(t)
	secondBackend := newQueuingSession("agent-second")
	agent.fresh = append(agent.fresh, secondBackend)

	send("first workspace turn")
	first := finishCompactWorkspaceTurn(t, agent, agent.initial, sessions, key, "first workspace turn")
	firstAgentID := first.GetAgentSessionID()

	send("/new fresh")
	send("second workspace turn")
	second := finishCompactWorkspaceTurn(t, agent, secondBackend, sessions, key, "second workspace turn")
	if second == first {
		t.Fatal("the second turn reused the first logical session")
	}

	send("/switch " + firstAgentID)
	switched := sessions.GetOrCreateActive(key)
	if switched == second || switched.GetAgentSessionID() != firstAgentID {
		t.Fatalf("/switch did not select the first agent conversation: logical=%q agent=%q", switched.ID, switched.GetAgentSessionID())
	}

	assertCompactRejectsStaleBackend(t, e, p, stateKey, secondBackend, second, switched, send)
}

func newCompactChannel(t *testing.T) (*Engine, *stubPlatformEngine, *workspaceCompactAgent, *SessionManager, string, string, func(string)) {
	t.Helper()
	const key = "test:workspace-channel:user"
	dir := t.TempDir()
	bound, effective := normalizeWorkspacePath(t.TempDir()), normalizeWorkspacePath(t.TempDir())
	p := &stubPlatformEngine{n: "test"}
	e := NewEngine("test", &stubCompressorAgent{cmd: "/compact"}, []Platform{p}, filepath.Join(dir, "root.json"), LangEnglish)
	t.Cleanup(e.cancel)
	e.SetAdminFrom("workspace-admin")
	e.SetMultiWorkspace(dir, filepath.Join(dir, "bindings.json"))
	e.SetProjectStateStore(NewProjectStateStore(filepath.Join(dir, "state.json")))
	e.SetAgentSessionIdleTimeout(time.Minute)
	channel := workspaceChannelKey("test", "workspace-channel")
	e.workspaceBindings.Bind("project:test", channel, "workspace-channel", bound)
	installCompactWorkspace(e, bound)
	agent, sessions := installCompactWorkspace(e, effective)
	stateKey := effective + ":" + key
	t.Cleanup(func() { e.cleanupInteractiveState(stateKey) })
	send := func(content string) {
		e.ReceiveMessage(p, &Message{Platform: "test", ChannelKey: "workspace-channel", SessionKey: key,
			UserID: "workspace-admin", Content: content, ReplyCtx: "ctx"})
	}
	send("/cd " + effective)
	if got := e.projectState.WorkspaceDirOverride(bound + ":" + key); got != effective {
		t.Fatalf("channel /cd stored %q, want %q. Replies: %v", got, effective, p.getSent())
	}
	return e, p, agent, sessions, key, stateKey, send
}

func finishCompactWorkspaceTurn(t *testing.T, agent *workspaceCompactAgent, backend *queuingAgentSession, sessions *SessionManager, key, prompt string) *Session {
	t.Helper()
	readCompactStart(t, agent, "")
	waitCompactSend(t, backend, 1, prompt)
	backend.events <- Event{Type: EventResult, Done: true, Content: "ready"}
	session := sessions.GetOrCreateActive(key)
	tfWait(t, func() bool { return !session.Busy() })
	if got, want := session.GetAgentSessionID(), backend.CurrentSessionID(); got != want {
		t.Fatalf("saved agent session = %q, want %q", got, want)
	}
	return session
}

func assertCompactRejectsStaleBackend(t *testing.T, e *Engine, p *stubPlatformEngine, stateKey string, backend *queuingAgentSession, old, active *Session, send func(string)) {
	t.Helper()
	e.interactiveMu.Lock()
	state := e.interactiveStates[stateKey]
	e.interactiveMu.Unlock()
	if state == nil {
		t.Fatal("the stale backend's workspace state was removed before /compact")
	}
	state.mu.Lock()
	token, owner, live := state.agentSessionIdleToken, state.logicalSessionID, state.agentSession
	state.mu.Unlock()
	if token == 0 || owner != old.ID || live != backend {
		t.Fatalf("expected the old conversation's idle backend: owner=%q token=%d backend=%t", owner, token, live == backend)
	}

	replies := len(p.getSent())
	send("/compact")
	if !strings.Contains(strings.Join(p.getSent()[replies:], "\n"), e.i18n.T(MsgCompressNoSession)) {
		// The pre-fix command starts an asynchronous send while holding the
		// new reservation. Let it finish before reporting the reproducer.
		waitCompactSend(t, backend, 2, "/compact")
		oldBusy, activeBusy := old.Busy(), active.Busy()
		backend.events <- Event{Type: EventResult, Done: true}
		tfWait(t, func() bool { return !active.Busy() })
		t.Fatalf("stale backend received /compact: old logical lock=%t, active logical lock=%t", oldBusy, activeBusy)
	}
	backend.sendMu.Lock()
	sends := len(backend.sendCalls)
	backend.sendMu.Unlock()
	if sends != 1 || old.Busy() || active.Busy() {
		t.Fatalf("rejected /compact changed sends or locks: sends=%d old=%t active=%t", sends, old.Busy(), active.Busy())
	}
	state.mu.Lock()
	stillIdle := state.agentSession == backend && state.agentSessionIdleToken == token && state.agentSessionIdleCancel != nil
	state.mu.Unlock()
	if !stillIdle {
		t.Fatal("rejected /compact changed the old backend's idle reservation")
	}

	// Fire the original callback without waiting out the full idle timeout.
	e.cleanupInteractiveStateForIdleToken(stateKey, state, token, time.Minute)
	waitCompactClosed(t, backend)
}

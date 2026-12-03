package core

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type r6CompactAgent struct {
	stubCompressorAgent
	start    func(string) (AgentSession, error)
	validate func(string) bool
}

func (a *r6CompactAgent) StartSession(_ context.Context, id string) (AgentSession, error) {
	return a.start(id)
}

func (a *r6CompactAgent) ValidateSessionID(_ context.Context, id string) bool {
	return a.validate == nil || a.validate(id)
}

func TestR6CompactPreservesFailedResume(t *testing.T) {
	for _, failure := range []string{"start", "validation"} {
		t.Run(failure, func(t *testing.T) {
			const key, savedID = "test:chat:resume", "original-agent-session"
			p := &stubPlatformEngine{n: "test"}
			resumed, fresh := newQueuingSession(savedID), newQueuingSession("empty-agent-session")
			agent := &r6CompactAgent{stubCompressorAgent: stubCompressorAgent{cmd: "/compact"}}
			var starts []string
			fail := true
			agent.validate = func(string) bool { return !fail || failure != "validation" }
			agent.start = func(id string) (AgentSession, error) {
				starts = append(starts, id)
				if id == "" {
					return fresh, nil
				}
				if fail {
					return nil, errors.New("transient resume failure")
				}
				return resumed, nil
			}
			path := filepath.Join(t.TempDir(), "sessions.json")
			e := NewEngine("test", agent, []Platform{p}, path, LangEnglish)
			t.Cleanup(e.cancel)
			session := e.sessions.GetOrCreateActive(key)
			session.SetAgentSessionID(savedID, agent.Name())
			e.sessions.Save()
			stopped := &interactiveState{toolLimitStopped: true, logicalSessionID: session.ID}
			e.interactiveStates[key] = stopped
			t.Cleanup(func() { e.cleanupInteractiveState(key) })
			compact := func() {
				e.ReceiveMessage(p, &Message{SessionKey: key, Platform: "test", Content: "/compact", ReplyCtx: "ctx"})
			}

			compact()
			if liveID := session.GetAgentSessionID(); liveID != savedID {
				waitCompactSend(t, fresh, 1, "/compact")
				fresh.events <- Event{Type: EventResult, Done: true}
				tfWait(t, func() bool { return !session.Busy() })
				t.Fatalf("failed resume replaced saved ID %q with %q and sent /compact to the fresh backend", savedID, liveID)
			}
			if diskID := NewSessionManager(path).GetOrCreateActive(key).GetAgentSessionID(); diskID != savedID {
				t.Fatalf("failed resume persisted ID %q, want %q", diskID, savedID)
			}
			var wantStarts []string
			wantError := "could not validate the saved session"
			if failure == "start" {
				wantStarts = append(wantStarts, savedID)
				wantError = "transient resume failure"
			}
			if !reflect.DeepEqual(starts, wantStarts) || session.Busy() ||
				!strings.Contains(strings.Join(p.getSent(), "\n"), wantError) {
				t.Fatalf("failure did not return a retryable error: starts=%q busy=%t replies=%v", starts, session.Busy(), p.getSent())
			}
			e.interactiveMu.Lock()
			sameState := e.interactiveStates[key] == stopped
			e.interactiveMu.Unlock()
			if !sameState || !stopped.toolLimitStopped {
				t.Fatal("failed resume replaced the stopped placeholder")
			}

			fail = false
			compact()
			wantStarts = append(wantStarts, savedID)
			if !reflect.DeepEqual(starts, wantStarts) {
				t.Fatalf("retry started IDs %q, want %q", starts, wantStarts)
			}
			waitCompactSend(t, resumed, 1, "/compact")
			resumed.events <- Event{Type: EventResult, Done: true}
			tfWait(t, func() bool { return !session.Busy() })
			if !strings.Contains(strings.Join(p.getSent(), "\n"), e.i18n.T(MsgCompressDone)) {
				t.Fatalf("did not complete compression after retry: %v", p.getSent())
			}
		})
	}
}

type r6LateIDBackend struct {
	*queuingAgentSession
	id atomic.Pointer[string]
}

func (b *r6LateIDBackend) CurrentSessionID() string {
	if id := b.id.Load(); id != nil {
		return *id
	}
	return ""
}

func TestR6ToolLimitPersistsFirstTurnAgentID(t *testing.T) {
	for _, tc := range []struct {
		name, eventID, wantID string
	}{
		{"backend only", "", "learned-during-tool"},
		{"event takes precedence", "reported-by-event", "reported-by-event"},
		{"sentinel falls back", ContinueSession, "learned-during-tool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const key = "test:chat:tool-first"
			p := &stubPlatformEngine{n: "test"}
			first := &r6LateIDBackend{queuingAgentSession: newQueuingSession("")}
			resumed := newQueuingSession(tc.wantID)
			starts := make(chan string, 2)
			agent := &r6CompactAgent{stubCompressorAgent: stubCompressorAgent{cmd: "/compact"}, start: func(id string) (AgentSession, error) {
				starts <- id
				switch id {
				case "":
					return first, nil
				case tc.wantID:
					return resumed, nil
				default:
					return nil, errors.New("unexpected resume ID")
				}
			}}
			path := filepath.Join(t.TempDir(), "sessions.json")
			e := NewEngine("test", agent, []Platform{p}, path, LangEnglish)
			t.Cleanup(e.cancel)
			t.Cleanup(func() { e.cleanupInteractiveState(key) })
			e.SetMaxToolStepsPerTurn(1)
			send := func(text string) {
				e.ReceiveMessage(p, &Message{SessionKey: key, Platform: "test", Content: text, ReplyCtx: "ctx"})
			}

			send("start with tools")
			waitCompactSend(t, first.queuingAgentSession, 1, "start with tools")
			if id := <-starts; id != "" {
				t.Fatalf("initial start requested %q instead of a fresh session", id)
			}
			session := e.sessions.GetOrCreateActive(key)
			if id := session.GetAgentSessionID(); id != "" {
				t.Fatalf("test backend published its ID before the first tool: %q", id)
			}
			lateID := "learned-during-tool"
			first.id.Store(&lateID)
			first.events <- Event{Type: EventToolUse, ToolName: "first"}
			first.events <- Event{Type: EventToolUse, ToolName: "second", SessionID: tc.eventID}
			waitCompactClosed(t, first.queuingAgentSession)
			tfWait(t, func() bool { return !session.Busy() })
			if id := NewSessionManager(path).GetOrCreateActive(key).GetAgentSessionID(); id != tc.wantID {
				t.Fatalf("first tool turn persisted ID %q, want %q", id, tc.wantID)
			}

			send("/compact")
			waitCompactSend(t, resumed, 1, "/compact")
			if id := <-starts; id != tc.wantID {
				t.Fatalf("compact resumed %q, want %q", id, tc.wantID)
			}
			resumed.events <- Event{Type: EventResult, Done: true}
			tfWait(t, func() bool { return !session.Busy() })
		})
	}
}

func TestR6AskUserQuestionCountsWithoutRawToolMessage(t *testing.T) {
	const key = "test:chat:question"
	p := &stubPlatformEngine{n: "test"}
	sess := newQueuingSession("question")
	a := &controllableAgent{nextSession: sess}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	t.Cleanup(e.cancel)
	t.Cleanup(func() { e.cleanupInteractiveState(key) })
	e.SetDisplayConfig(DisplayCfg{ToolMessages: true})
	e.SetMaxToolStepsPerTurn(1)

	e.ReceiveMessage(p, &Message{SessionKey: key, Platform: "test", UserID: "user", Content: "ask a question", ReplyCtx: "ctx"})
	waitCompactSend(t, sess, 1, "ask a question")
	sess.events <- Event{Type: EventToolUse, ToolName: "AskUserQuestion", ToolInput: "raw-question-input"}
	sess.events <- Event{Type: EventPermissionRequest, RequestID: "question", ToolName: "AskUserQuestion", Questions: testQuestions()}
	tfWait(t, func() bool {
		return strings.Contains(strings.Join(p.getSent(), "\n"), "Which database?")
	})
	if sent := strings.Join(p.getSent(), "\n"); strings.Contains(sent, "raw-question-input") || strings.Contains(sent, "AskUserQuestion") {
		t.Fatalf("raw AskUserQuestion tool display preceded the interactive prompt: %s", sent)
	}
	if !e.handlePendingPermission(p, &Message{SessionKey: key, UserID: "user", Content: "1", ReplyCtx: "ctx"}, "1", key) {
		t.Fatal("interactive question did not accept an answer")
	}
	sess.events <- Event{Type: EventToolUse, ToolName: "tool-after-answer"}
	waitCompactClosed(t, sess)
	tfWait(t, func() bool { return !e.sessions.GetOrCreateActive(key).Busy() })
	if sent := strings.Join(p.getSent(), "\n"); !strings.Contains(sent, e.i18n.Tf(MsgToolStepLimit, 1)) {
		t.Fatalf("AskUserQuestion did not count toward the tool cap: %s", sent)
	}
}

func TestR6QueuedHandoffRetiresIdleTokenBeforeUsingBackend(t *testing.T) {
	const key, token = "test:chat:idle-handoff", 42
	p := &stubPlatformEngine{n: "test"}
	e := NewEngine("test", &stubAgent{}, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	t.Cleanup(e.cancel)
	session := e.sessions.GetOrCreateActive(key)
	if !session.TryLock() {
		t.Fatal("could not reserve the queued handoff")
	}
	backend := &compactRaceBackend{
		queuingAgentSession: newQueuingSession("idle-handoff"),
		checking:            make(chan struct{}), release: make(chan struct{}),
	}
	idle, cancelIdle := context.WithCancel(context.Background())
	t.Cleanup(cancelIdle)
	state := &interactiveState{
		agentSession: backend, agentSessionIdleToken: token, agentSessionIdleCancel: cancelIdle,
		pendingMessages: []queuedMessage{{platform: p, replyCtx: "ctx", content: "queued work"}},
	}
	e.interactiveStates[key] = state
	t.Cleanup(func() { e.cleanupInteractiveState(key) })

	done := make(chan bool, 1)
	go func() { done <- e.drainPendingMessages(state, session, e.sessions, key) }()
	select {
	case <-backend.checking:
	case <-time.After(3 * time.Second):
		close(backend.release)
		t.Fatal("queued handoff did not reach its first liveness check")
	}

	// Run the old callback while the queue is empty but the Send has yet
	// to start. It must already have lost ownership of the backend.
	e.cleanupInteractiveStateForIdleToken(key, state, token, time.Minute)
	close(backend.release)
	if idle.Err() == nil || backend.closed.Load() {
		t.Fatal("queued handoff left the old idle callback free to close its backend")
	}
	waitCompactSend(t, backend.queuingAgentSession, 1, "queued work")
	backend.events <- Event{Type: EventResult, Done: true, Content: "queued done"}
	select {
	case drained := <-done:
		if !drained || session.Busy() {
			t.Fatal("queued handoff did not release the logical session")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued handoff did not finish")
	}
}

func TestR6QueuedToolLimitDoesNotFailScheduledTurn(t *testing.T) {
	for _, kind := range []string{"cron", "timer"} {
		t.Run(kind, func(t *testing.T) {
			e, platform, agent := qxEnv(t)
			e.SetMaxToolStepsPerTurn(1)
			const key = "test:chat:commander"
			receive := func(prompt string) {
				e.ReceiveMessage(platform, &Message{Platform: "test", SessionKey: key, UserID: "commander", Content: prompt,
					ReplyCtx: tfContext{"chat", "", "root"}})
			}
			receive("seed")
			tfNext(t, agent, "seed").s.finish("ready")
			qxIdle(t, e, key)

			done := make(chan error, 1)
			go func() {
				if kind == "cron" {
					done <- e.ExecuteCronJob(&CronJob{ID: "scheduled", SessionKey: key, Prompt: "scheduled work", SessionMode: "reuse"})
				} else {
					done <- e.ExecuteTimerJob(&TimerJob{ID: "scheduled", SessionKey: key, Prompt: "scheduled work", SessionMode: "reuse"})
				}
			}()
			scheduled := tfNext(t, agent, "scheduled work")
			receive("queued work")
			e.interactiveMu.Lock()
			state := e.interactiveStates[key]
			e.interactiveMu.Unlock()
			state.mu.Lock()
			queued := len(state.pendingMessages)
			state.mu.Unlock()
			if queued != 1 {
				t.Fatalf("queued path not reached: pending=%d", queued)
			}
			scheduled.s.finish("scheduled done")
			turn := tfNext(t, agent, "queued work")
			for range 2 {
				turn.s.events <- Event{Type: EventToolUse, ToolName: "tool"}
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("queued turn changed the scheduled outcome: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("scheduled call did not return")
			}
			if sent := strings.Join(platform.getSent(), "\n"); !strings.Contains(sent, "scheduled done") ||
				!strings.Contains(sent, e.i18n.Tf(MsgToolStepLimit, 1)) {
				t.Fatalf("missing scheduled completion or queued guard notice: %s", sent)
			}
			qxIdle(t, e, key)
		})
	}
}

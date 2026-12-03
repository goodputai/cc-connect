package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ErrAgentHistoryRejected marks a backend error known to require a fresh native
// conversation. Adapters classify their provider's error before returning it.
var ErrAgentHistoryRejected = errors.New("agent conversation history rejected")

const (
	historyRecoveryEntries    = 12
	historyRecoveryEntryBytes = 2048
)

type historyRecoveryInput struct {
	prompt string
	images []ImageAttachment
	files  []FileAttachment
}

func newHistoryRecoveryInput(goalObjective bool, prompt string, images []ImageAttachment, files []FileAttachment) *historyRecoveryInput {
	if goalObjective {
		return nil
	}
	return &historyRecoveryInput{prompt: prompt, images: images, files: files}
}

func recoveryTail(text string) string {
	if len(text) <= historyRecoveryEntryBytes {
		return text
	}
	offset := len(text) - historyRecoveryEntryBytes
	for offset < len(text) && !utf8.RuneStart(text[offset]) {
		offset++
	}
	return "… " + text[offset:]
}

func (input *historyRecoveryInput) handoff(history []HistoryEntry, partial string) string {
	// The bridge already appended the current input before sending it. Keep it
	// only in the current request, where it can be forwarded without truncation.
	if len(history) != 0 && history[len(history)-1].Role == "user" {
		history = history[:len(history)-1]
	}
	var out strings.Builder
	out.WriteString("[cc-connect automatic handoff]\nThe backend rejected its previous tool-call history. Continue the current request using the recent transcript as context. Earlier operations may already have taken effect. Check the current state before repeating any side-effecting action.\n\nRecent transcript (one JSON entry per line):\n")
	for _, entry := range history {
		line, _ := json.Marshal(HistoryEntry{Role: entry.Role, Content: recoveryTail(entry.Content), Timestamp: entry.Timestamp})
		out.Write(line)
		out.WriteByte('\n')
	}
	if partial != "" {
		line, _ := json.Marshal(recoveryTail(partial))
		out.WriteString("\nPartial assistant output before the failure: ")
		out.Write(line)
		out.WriteByte('\n')
	}
	out.WriteString("\nCurrent request:\n")
	out.WriteString(input.prompt)
	return out.String()
}

// Keep the bridge session and its foreground ownership. Only the native ID and
// process change: the existing queue, platform route and turn receipt still
// describe the same input.
func (e *Engine) restartRejectedAgentHistory(state *interactiveState, session *Session, sessions *SessionManager, key string) (AgentSession, error) {
	state.mu.Lock()
	old, agent, platform, route := state.agentSession, state.agent, state.platform, state.rotationRouteKey
	state.mu.Unlock()
	oldID := session.GetAgentSessionID()
	if old == nil || oldID == "" || state.isStopped() || e.ctx.Err() != nil {
		return nil, fmt.Errorf("rejected conversation is no longer active")
	}
	if agent == nil {
		agent = e.agent
	}
	if route == "" {
		route = key
	}

	e.sessionSpawnMu.Lock()
	restoreActiveProviderFromSession(agent, session)
	if injector, ok := agent.(PlatformPromptInjector); ok {
		prompt := ""
		if formatter, ok := platform.(FormattingInstructionProvider); ok {
			prompt = formatter.FormattingInstructions()
		}
		injector.SetPlatformPrompt(prompt)
	}
	e.injectRotationEnv(agent, route, session.ID, sessions.RotationScope())
	fresh, err := agent.StartSession(e.ctx, "")
	e.sessionSpawnMu.Unlock()
	if err != nil {
		return nil, err
	}

	e.interactiveMu.Lock()
	state.mu.Lock()
	active := e.interactiveStates[key] == state && state.agentSession == old && !state.stopped && e.ctx.Err() == nil && session.GetAgentSessionID() == oldID
	if active {
		session.SetAgentSessionID(fresh.CurrentSessionID(), agent.Name())
		err = sessions.SaveError()
		if err == nil {
			state.agentSession = fresh
			state.eventsNeedResync = false
			state.midTurnReady = false
		} else {
			session.SetAgentSessionID(oldID, agent.Name())
		}
	}
	state.mu.Unlock()
	e.interactiveMu.Unlock()
	if !active || err != nil {
		e.closeAgentSessionWithTimeout(key, fresh)
		if err != nil {
			return nil, fmt.Errorf("save fresh backend session: %w", err)
		}
		return nil, fmt.Errorf("rejected conversation was replaced or stopped")
	}

	// An old process can still be winding down. It no longer owns the event
	// channel and its Close is independent of the handoff's first Send.
	go e.closeAgentSessionWithTimeout(key, old)
	return fresh, nil
}

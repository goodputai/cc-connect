package core

import (
	"errors"
	"log/slog"
)

// Each foreground input owns a separate mailbox. Only the foreground reader
// may detach its backend. Retiring a mailbox never wakes the next input.
type pushRequest struct {
	platform Platform
	replyCtx any
	target   *Session
}

func (e *Engine) cmdPush(p Platform, msg *Message, routes ...foregroundRoute) {
	var key string
	var sessions *SessionManager
	if len(routes) > 0 {
		key, sessions = routes[0].interactiveKey, routes[0].sessions
	} else {
		key = e.interactiveKeyForSessionKey(msg.SessionKey)
		_, sessions = e.sessionContextForKey(msg.SessionKey)
	}
	result := e.requestPush(key, msg.SessionKey, pushRequest{
		platform: p, replyCtx: msg.ReplyCtx, target: sessions.LookupActive(msg.SessionKey),
	})
	e.reply(p, msg.ReplyCtx, e.i18n.T(result))
}

func (e *Engine) requestPush(key, route string, req pushRequest) MsgKey {
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	state := e.interactiveStates[key]
	if state == nil {
		return MsgPushEmpty
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	// Native deferred queues belong to the adapter. A synchronous prompt
	// that needs CancelTurn cannot wait for its Send receipt either.
	if _, native := state.agentSession.(DeferredMessageSender); native {
		return MsgPushUnavailable
	}
	if len(state.pendingMessages) == 0 {
		return MsgPushEmpty
	}
	_, synchronous := state.agentSession.(AgentSessionCanceller)
	if synchronous {
		return MsgPushUnavailable
	}
	if req.target == nil || state.logicalSessionID != req.target.ID || state.rotationRouteKey != route {
		return MsgPushEmpty
	}
	if state.psSending != 0 || state.stopped || state.pending != nil || state.push == nil || state.pushSending {
		return MsgPushUnavailable
	}
	select {
	case state.push <- req:
	default: // same turn already has a request
	}
	return MsgPushRequested
}

// Recover only after the closing backend has acknowledged termination.
// The caller still holds the logical Session reservation. Startup validates
// the placeholder under interactiveMu before adopting the whole FIFO.
func (e *Engine) resumePush(state *interactiveState, session *Session, sm *SessionManager, key string) *interactiveState {
	state.mu.Lock()
	if !state.pushRecovery || state.stopped || len(state.pendingMessages) == 0 {
		state.mu.Unlock()
		return state
	}
	next, agent, route := state.pendingMessages[0], state.agent, state.rotationRouteKey
	state.mu.Unlock()
	fresh, err := e.startInteractiveStateWith(key, next.platform, next.replyCtx, session, sm, agent, route,
		interactiveStartOptions{Expected: state, Push: true})
	if err != nil {
		e.failPush(state, err)
		return state
	}
	if fresh != state {
		e.watchTopicWork(route, fresh)
	}
	return fresh
}

// Seal the placeholder before reporting failure. Arrivals during the
// notifications must not get a queue acknowledgement with no consumer.
func (e *Engine) failPush(state *interactiveState, err error) {
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		return // /stop or another lifecycle command owns the queue
	}
	// Keep the reservation visible through the last failure notice.
	state.markStoppedLocked()
	state.pushSealed = true
	state.mu.Unlock()
	slog.Warn("push handoff failed", "error", err)
	e.notifyDroppedQueuedMessages(state, errors.New(e.i18n.T(MsgPushFailed)))
}

// Captured by the foreground event reader before detaching its backend.
type pushTurn struct {
	mailbox   chan pushRequest
	backend   AgentSession
	session   *Session
	sessions  *SessionManager
	agentName string
	resumeID  string
}

// Verify the current input before allowing a late recall to cancel a switch
// scheduled by its successor. The stop path calls match under both locks.
func (e *Engine) stopRecalledMessage(key string, expected *interactiveState, id string) bool {
	return e.stopInteractiveSessionMatching(key, false, func(s *interactiveState) bool {
		if (expected != nil && s != expected) || s.currentMessageID != id || s.stopped {
			return false
		}
		if _, ok := s.agentSession.(AgentSessionCanceller); !ok {
			s.markStoppedLocked()
		}
		return true
	}, func() {})
}

// An ID read from a backend can arrive after /new cleared the old session.
// Commit only while the same turn still owns the backend, then persist unlocked.
func (e *Engine) rememberTurnSession(state *interactiveState, backend AgentSession, session *Session, sm *SessionManager, id string) bool {
	state.mu.Lock()
	if state.stopped || state.agentSession != backend || (state.logicalSessionID != "" && state.logicalSessionID != session.ID) {
		state.mu.Unlock()
		return false
	}
	old := session.GetAgentSessionID()
	agentName := e.agent.Name()
	if state.agent != nil {
		agentName = state.agent.Name()
	}
	if old != id {
		session.SetAgentSessionID(id, agentName)
	}
	state.mu.Unlock()
	if old == "" {
		if name := session.GetName(); name != "" && name != "session" && name != "default" {
			sm.SetSessionName(id, name)
		}
	}
	if old != id {
		sm.Save()
	}
	return true
}

var errPushConflict = errors.New("another session is handing off queued messages")

// Management can change the active session without changing the interactive
// key. The original foreground turn still owns the FIFO until it unlocks.
func (s *interactiveState) otherPushOwnerLocked(owner *Session) bool {
	return s.pushOwner != nil && s.pushOwner != owner && s.pushOwner.Busy()
}

func (e *Engine) pushConflict(key string, owner *Session) bool {
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	state := e.interactiveStates[key]
	if state == nil {
		return false
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.otherPushOwnerLocked(owner)
}

// Called under rotationMu, immediately before registering a switch.
func (e *Engine) pushInProgress(key string, owner *Session) bool {
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	state := e.interactiveStates[key]
	if state == nil {
		return false
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.otherPushOwnerLocked(owner) {
		return true
	}
	return state.logicalSessionID == owner.ID &&
		(state.pushRecovery || state.pushSealed || (state.pushDrain && (state.stopped || state.push == nil))) && owner.Busy()
}

// Called under interactiveMu and state.mu. An in-flight drain still owns
// the reservation. Preserve the route for idle operations after it unlocks,
// but never expose the old queue or backend to a new foreground owner.
func (e *Engine) sealPushLocked(key string, state *interactiveState) bool {
	if !state.pushRecovery && !state.pushDrain {
		return false
	}
	state.markStoppedLocked()
	e.interactiveStates[key] = &interactiveState{
		stopped: true, pushSealed: true, logicalSessionID: state.logicalSessionID,
		platform: state.platform, replyCtx: state.replyCtx, agent: state.agent,
		rotationRouteKey: state.rotationRouteKey, workspaceDir: state.workspaceDir,
	}
	return true
}

// A later reservation may replace a closed route with an empty startup
// placeholder. Never reopen the retired state or inherit its control signals.
// Called under interactiveMu after acquiring the new session reservation.
func (s *interactiveState) replaceablePushSeal() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pushSealed && s.stopped && !s.pushRecovery && !s.pushDrain && s.pushOwner == nil && s.agentSession == nil && len(s.pendingMessages) == 0
}

func (s *interactiveState) isPushSealedTombstone() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pushSealed && s.stopped && s.agentSession == nil
}

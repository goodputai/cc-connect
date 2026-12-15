package core

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Stop only the reader whose FIFO has been paused. On a slow platform
// operation leave the done barrier installed, with one owner for resumption.
func (e *Engine) takeNativeReader(state *interactiveState, as AgentSession, session *Session, sm *SessionManager, key string) error {
	state.mu.Lock()
	if state.readerMoving || state.agentSession != as || state.stopped {
		state.mu.Unlock()
		return errors.New("native reader unavailable")
	}
	cancel, done := state.unsolicitedCancel, state.unsolicitedDone
	state.unsolicitedCancel, state.unsolicitedDone = nil, nil
	state.readerMoving = true
	state.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	clear := func() {
		state.mu.Lock()
		state.readerMoving = false
		state.mu.Unlock()
	}
	if done == nil {
		clear()
		return nil
	}
	select {
	case <-done:
		clear()
		return nil
	case <-e.ctx.Done():
		clear()
		return e.ctx.Err()
	case <-time.After(unsolicitedReaderStopTimeout):
		go func() {
			select {
			case <-done:
			case <-e.ctx.Done():
				clear()
				return
			}
			e.interactiveMu.Lock()
			state.mu.Lock()
			ok := e.interactiveStates[key] == state && state.agentSession == as && !state.stopped && e.ctx.Err() == nil
			workspace := state.workspaceDir
			state.mu.Unlock()
			e.interactiveMu.Unlock()
			if ok {
				e.startUnsolicitedReader(state, session, sm, key, workspace)
			}
			clear()
		}()
		return errors.New("native reader did not stop")
	}
}

func (e *Engine) reserveNativeInput(s *interactiveState, as AgentSession, session *Session, sm *SessionManager, key string) (NativeInput, error) {
	s.mu.Lock()
	w := s.topicWork
	ok := s.agentSession == as && !s.stopped && !s.rotationFinalizing && !s.readerMoving
	s.mu.Unlock()
	if !ok {
		return nil, errors.New("native input unavailable")
	}
	var acked uint64
	if w != nil && w.as == as {
		acked = w.baseCompleted + w.resultsAcked.Load()
	}
	t, err := as.(NativeInputReserver).ReserveInput(acked)
	if err != nil {
		return nil, err
	}
	if err = e.takeNativeReader(s, as, session, sm, key); err != nil {
		t.Release()
		return nil, err
	}
	return t, nil
}

func (e *Engine) awaitNative(t NativeInput, s *interactiveState) error {
	select {
	case <-t.Ready():
		return t.Outcome()
	case <-s.stopSignal():
		return context.Canceled
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
}

// Native inputs use one foreground path, including inputs popped from the
// busy queue. Never move replyCtx or consume Events until the adapter confirms
// the start. A refusal leaves any unsolicited successor with its old reader.
func (e *Engine) runNativeInput(s *interactiveState, as AgentSession, session *Session, sm *SessionManager, key string, p Platform, m *Message, started time.Time, marker string) (ret error) {
	s.mu.Lock()
	s.rotationOutcome = rotationTurnOutcome{}
	s.midTurnReady = false
	s.mu.Unlock()
	defer func() {
		if ret == nil {
			return
		}
		if _, alreadyReported := ret.(*nativeTurnError); alreadyReported {
			return
		}
		if m.queueTurn != nil {
			m.queueTurn.finish(queueReportFailed, "start_failed", "")
		}
		s.mu.Lock()
		unowned := s.nativeOwner != as && s.agentSession == as
		s.mu.Unlock()
		if unowned && (agentTurnRunning(as) || nativeTurnOutstanding(s)) {
			e.closeAgentSessionWithTimeout(key, as)
		}
		if !errors.Is(ret, context.Canceled) && !errors.Is(ret, errGoalCanceled) && e.ctx.Err() == nil {
			e.reply(p, m.ReplyCtx, e.i18n.Tf(MsgError, ret))
		}
	}()
	if q := m.queuedOrigin; q != nil && q.goalAuto {
		// A rotation failure may hand a queued attachment to a newly
		// resumed adapter. There is no foreground turn to arm its reader.
		s.mu.Lock()
		cold := s.nativeOwner != as
		s.mu.Unlock()
		if cold && nativeTurnOutstanding(s) {
			return errors.New("unowned native turn before deferred input")
		}
		if err := e.sendQueuedGoal(s, as, q.goalSeq, q.content, p, m.ReplyCtx, *q); err != nil {
			return err
		}
		s.mu.Lock()
		if s.agentSession == as && !s.stopped {
			s.eventsNeedResync = false
		}
		s.mu.Unlock()
		return nil
	}
	if m.goalObjective && !e.validGoal(s, as, m) {
		return errGoalCanceled
	}
	t, err := e.reserveNativeInput(s, as, session, sm, key)
	if err != nil {
		return err
	}
	defer t.Release()
	if first := session.FirstInput(); first != nil && first.State == "pending" {
		if err := sm.SetFirstInputState(session, "in_flight"); err != nil {
			return err
		}
	}
	prompt := e.buildSenderPrompt(m.Content, m.UserID, m.UserName, m.Platform, m.SessionKey, m.ChannelKey)
	receipt := make(chan error, 1)
	go func() {
		var failure error
		if m.goalObjective {
			var info GoalInfo
			s.goalControlMu.Lock()
			if !e.validGoal(s, as, m) {
				failure = errGoalCanceled
				t.Release()
			} else {
				info, failure = t.SetGoal(m.Content)
			}
			s.goalControlMu.Unlock()
			if failure == nil {
				// The set RPC confirms the objective, not ownership of a turn.
				// Keep the reader gated until the adapter confirms the start.
				e.reply(p, m.ReplyCtx, fmt.Sprintf("goal 已设置（%s）：%s\n达成或要停止时发 /goal clear。", info.Status, info.Objective))
			}
			if m.goalStarted != nil {
				m.goalStarted()
			}
		} else {
			failure = t.Send(prompt, m.MessageID, m.Images, m.Files)
		}
		if failure == nil {
			failure = t.Outcome()
		}
		receipt <- recordInputReceipt(sm, session, failure)
	}()
	if err := e.awaitNative(t, s); err != nil {
		return err
	}
	s.mu.Lock()
	if s.stopped || s.agentSession != as {
		s.mu.Unlock()
		return context.Canceled
	}
	s.nativeOwner = as
	s.eventsNeedResync = false
	s.rotationRouteKey = m.SessionKey
	s.platform, s.replyCtx = p, m.ReplyCtx
	s.currentMessageID, s.currentTurnUserMessageTimeMs = m.MessageID, m.UserMessageTimeMs
	s.queueTurn, s.fromVoice, s.sideText = m.queueTurn, m.FromVoice, ""
	s.midTurnReady = true
	s.mu.Unlock()
	stopRecall := e.startMessageRecallMonitor(key)
	defer stopRecall()
	var stopTyping func()
	if ti, ok := p.(TypingIndicator); ok {
		stopTyping = ti.StartTyping(e.ctx, m.ReplyCtx)
	}
	turnErr := e.processInteractiveEvents(s, session, sm, key, m.MessageID, started, stopTyping, receipt, m.ReplyCtx, interactiveTurnTracking{queueTurn: m.queueTurn, restartMarker: marker, recoveryInput: newHistoryRecoveryInput(m.goalObjective, prompt, m.Images, m.Files)})
	if turnErr != nil {
		return &nativeTurnError{turnErr}
	}
	return nil
}

type nativeTurnError struct{ error }

func (e *nativeTurnError) Unwrap() error { return e.error }

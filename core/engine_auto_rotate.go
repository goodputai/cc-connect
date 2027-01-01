package core

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"
)

type autoCompressConfig struct {
	maxTokens int
	minGap    time.Duration
}

// AutoRotateConfig is published as an immutable snapshot on startup and reload.
type AutoRotateConfig struct {
	Enabled                                       bool
	MaxTokens, AfterCompactMaxTokens, MaxCompacts int
	HandoffTimeout                                time.Duration
	HandoffMaxBytes                               int
	Cooldown                                      time.Duration
	SilentNotice                                  bool
	MidTurnWarnTokens, MidTurnBrakeTokens         int
}

func (e *Engine) SetAutoRotateConfig(cfg AutoRotateConfig) {
	if cfg.HandoffTimeout <= 0 {
		cfg.HandoffTimeout = 45 * time.Second
	}
	if cfg.HandoffMaxBytes <= 0 {
		cfg.HandoffMaxBytes = 4096
	}
	e.autoRotateCfg.Store(&cfg)
}

func (e *Engine) getAutoRotateConfig() AutoRotateConfig {
	if cfg := e.autoRotateCfg.Load(); cfg != nil {
		return *cfg
	}
	return AutoRotateConfig{}
}

type autoRotateTrigger struct {
	Tokens     int
	Generation uint64
}

func shouldAutoRotate(cfg AutoRotateConfig, used, compacts int) bool {
	return cfg.Enabled && ((cfg.MaxTokens > 0 && used >= cfg.MaxTokens) ||
		(cfg.AfterCompactMaxTokens > 0 && compacts >= cfg.MaxCompacts && used >= cfg.AfterCompactMaxTokens))
}

func coolingDown(last time.Time, cfg AutoRotateConfig) bool {
	return !last.IsZero() && time.Since(last) < cfg.Cooldown
}

// A queued turn gets a new cancellation scope and its own two thresholds.
// Only the foreground event reader writes these flags.
type midTurnMonitor struct {
	ctx                 context.Context
	cancel              context.CancelFunc
	warnSent, brakeSent bool
}

func newMidTurnMonitor(parent context.Context) midTurnMonitor {
	ctx, cancel := context.WithCancel(parent)
	return midTurnMonitor{ctx: ctx, cancel: cancel}
}

func (e *Engine) observeContextStep(turn *midTurnMonitor, state *interactiveState, session *Session, backend AgentSession) {
	reporter, ok := backend.(ContextUsageReporter)
	if !ok {
		return
	}
	used := contextUsageUsedTokens(reporter.GetContextUsage())
	if used <= 0 {
		return
	}
	session.SetLastContextTokens(used)
	cfg := e.getAutoRotateConfig()
	if !cfg.Enabled {
		return
	}
	notify := func(sent *bool, limit int, msg MsgKey) {
		if *sent || limit <= 0 || used < limit {
			return
		}
		*sent = true
		slog.Warn("mid-turn context threshold reached", "session", session.ID, "context_tokens", used, "threshold", limit, "level", msg)
		if sender, ok := backend.(MidTurnMessageSender); ok {
			e.dispatchMidTurnSoftBrake(turn.ctx, state, backend, sender, e.i18n.T(msg))
		}
	}
	notify(&turn.warnSent, cfg.MidTurnWarnTokens, MsgContextWarning)
	notify(&turn.brakeSent, cfg.MidTurnBrakeTokens, MsgContextBrake)
}

func (e *Engine) dispatchMidTurnSoftBrake(ctx context.Context, state *interactiveState, backend AgentSession, sender MidTurnMessageSender, text string) {
	if _, ok := backend.(GoalTurnRunning); ok {
		// Turn-addressed RPC can block while waiting for the event reader.
		go func() {
			if ctx.Err() != nil {
				return
			}
			state.mu.Lock()
			ready := !state.stopped && !state.rotationFinalizing && state.agentSession == backend && (state.midTurnReady || agentTurnRunning(backend))
			// The RPC may return after the reader has advanced to another turn.
			queueTurn := state.queueTurn
			state.mu.Unlock()
			if ready && ctx.Err() == nil {
				if err := sender.SendMidTurn(text, "", nil, nil); err != nil {
					slog.Debug("context reminder rejected", "error", err)
				} else if queueTurn != nil {
					queueTurn.recordEvent(time.Now())
				}
			}
		}()
		return
	}
	// Unaddressed writes must finish before terminal result handling.
	state.mu.Lock()
	defer state.mu.Unlock()
	if ctx.Err() == nil && state.agentSession == backend {
		if _, err := injectIntoStateLocked(state, text, "", nil, nil); err != nil {
			slog.Debug("context reminder rejected", "error", err)
		}
	}
}

func (e *Engine) currentRotationGeneration(key string) uint64 {
	e.rotationMu.Lock()
	defer e.rotationMu.Unlock()
	return e.rotationGeneration[key]
}

// The lifecycle or a superseding registration closes this channel under mu.
// In particular, graceful cancellation does not close the backend's stopCh.
func (s *interactiveState) cancelAutoRotateLocked() {
	if s.autoRotateCancelCh != nil {
		close(s.autoRotateCancelCh)
		s.autoRotateCancelCh = nil
	}
}

func (e *Engine) finishAutoRotation(state *interactiveState, session *Session, sm *SessionManager, key, route string) bool {
	state.mu.Lock()
	trigger, outcome, stopped, last := state.pendingAutoRotate, state.rotationOutcome, state.stopped, state.lastAutoRotateAttemptAt
	state.pendingAutoRotate = nil
	state.mu.Unlock()
	if trigger == nil || stopped || !outcome.Complete || !outcome.Delivered || e.ctx.Err() != nil {
		return false
	}
	if route == "" {
		route = rotationSessionKey(key)
	}
	cfg := e.getAutoRotateConfig()
	if !cfg.Enabled || coolingDown(last, cfg) || sm.LookupActive(route) != session {
		return false
	}

	e.rotationMu.Lock()
	_, pending := sm.PendingRotation(route, session.ID)
	if pending || e.rotationWorkers[key] || e.rotationLifecycle[route] > 0 || e.rotationGeneration[key] != trigger.Generation || e.pushInProgress(key, session) {
		e.rotationMu.Unlock()
		return false
	}
	if e.rotationWorkers == nil {
		e.rotationWorkers = make(map[string]bool)
	}
	e.rotationWorkers[key] = true
	e.rotationMu.Unlock()

	var reserved *Session
	defer func() {
		e.rotationMu.Lock()
		delete(e.rotationWorkers, key)
		e.rotationMu.Unlock()
		if reserved != nil {
			e.releaseRotationReservation(reserved, sm, key)
		}
		e.topicIdle(route)
	}()
	unlock, err := e.rotationWorkStateGate(state, true)
	if err != nil {
		return false
	}
	unlock()
	e.stopUnsolicitedReader(state)
	cancel := make(chan struct{})
	state.mu.Lock()
	state.midTurnReady = false
	state.autoRotateCancelCh = cancel
	oldAS, agent := state.agentSession, state.agent
	state.mu.Unlock()
	if agent == nil {
		agent, _ = e.sessionContextForKey(route)
	}
	var sourceDirty, sourceClosed bool
	defer func() {
		// A late private result cannot be drained reliably. Take ownership
		// before Close so a simultaneous stop/cleanup cannot close it twice.
		if reserved == nil && (sourceDirty || sourceClosed) {
			e.interactiveMu.Lock()
			state.mu.Lock()
			owned := state.agentSession == oldAS && !state.stopped
			if owned {
				state.agentSession = nil
				state.rotationRecovery = true
				state.eventsNeedResync = true
			}
			state.mu.Unlock()
			e.interactiveMu.Unlock()
			if owned && sourceDirty && !sourceClosed && oldAS != nil {
				rememberRotationSource(state, session, oldAS, agent)
				if err := e.closeRotationSource(oldAS, "auto-rotate-abort"); err != nil {
					slog.Warn("closing interrupted handoff", "session", session.ID, "error", err)
				}
			}
		}
		state.mu.Lock()
		state.rotationFinalizing = false
		state.autoRotateCancelCh = nil
		state.mu.Unlock()
	}()
	// Registration and cancellation can race with installing cancel above.
	abortRequested := func() bool {
		e.rotationMu.Lock()
		defer e.rotationMu.Unlock()
		_, pending := sm.PendingRotation(route, session.ID)
		return e.ctx.Err() != nil || state.isStopped() || e.rotationGeneration[key] != trigger.Generation ||
			e.rotationLifecycle[route] > 0 || pending || e.pushInProgress(key, session) || sm.LookupActive(route) != session
	}
	if abortRequested() {
		return false
	}
	var text string
	if oldAS != nil && oldAS.Alive() {
		e.drainAgentSessionEvents(state, oldAS, session, sm, key)
		if abortRequested() {
			return false
		}
		// An abandoned private turn must never be relayed to the chat by
		// the unsolicited reader when ownership returns to the source.
		state.mu.Lock()
		state.eventsNeedResync = true
		state.mu.Unlock()
		var clean, aborted bool
		text, clean, aborted = e.generateAutoHandoff(state, oldAS, cancel, cfg)
		sourceDirty = !clean
		if aborted {
			return false
		}
	}
	if abortRequested() {
		return false
	}
	if text == "" {
		text = buildFallbackAutoHandoff(session, trigger, cfg.HandoffMaxBytes)
	}
	op, err := sm.PrepareAutoRotation(route, session.ID, fmt.Sprintf("auto-%s-%d", session.ID, time.Now().UnixNano()), text)
	if err != nil {
		if err != ErrRotationStale {
			recordAutoRotateFailure(state, err)
		}
		return false
	}
	reserved, sourceClosed = e.commitAutoRotation(sm, session, state, key, op, trigger, oldAS, agent, cfg)
	return reserved != nil
}

// generateAutoHandoff owns Events until this private turn ends. A blocked
// synchronous Send must not prevent permission handling or cancellation.
func (e *Engine) generateAutoHandoff(state *interactiveState, as AgentSession, cancel <-chan struct{}, cfg AutoRotateConfig) (text string, clean bool, aborted bool) {
	timer := time.NewTimer(cfg.HandoffTimeout)
	defer timer.Stop()
	stop := state.stopSignal()
	prompt := fmt.Sprintf("Write only a concise handoff for the next session in the conversation language (up to %d UTF-8 bytes). Include the user's objective, constraints, completed work, evidence and outstanding steps. Do not invoke tools, request permissions or take actions.", cfg.HandoffMaxBytes)
	sent := make(chan error, 1)
	go func() {
		select {
		case <-cancel:
			return
		case <-stop:
			return
		case <-e.ctx.Done():
			return
		default:
			sent <- as.Send(prompt, "", nil, nil)
		}
	}()
	events := as.Events()
	var streamed strings.Builder
	for {
		select {
		case <-stop:
			return "", false, true
		case <-cancel:
			return "", false, true
		case <-e.ctx.Done():
			return "", false, true
		case <-timer.C:
			return "", false, false
		case err := <-sent:
			if err != nil {
				return "", true, false
			}
		case event, ok := <-events:
			if !ok {
				return "", true, false
			}
			switch event.Type {
			case EventText:
				// Some adapters stream all text and send only a terminal marker.
				if remaining := cfg.HandoffMaxBytes - streamed.Len(); remaining > 0 {
					streamed.WriteString(limitHandoff(event.Content, remaining))
				}
			case EventPermissionRequest:
				if err := as.RespondPermission(event.RequestID, PermissionResult{Behavior: "deny"}); err != nil {
					slog.Warn("handoff permission denial failed", "error", err)
				}
				return "", false, false
			case EventToolUse, EventError:
				return "", false, false
			case EventResult:
				if event.Done {
					text := strings.TrimSpace(event.Content)
					if text == "" {
						text = strings.TrimSpace(streamed.String())
					}
					return limitHandoff(text, cfg.HandoffMaxBytes), true, false
				}
			}
		}
	}
}

func limitHandoff(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

func buildFallbackAutoHandoff(s *Session, trigger *autoRotateTrigger, limit int) string {
	history := s.GetHistory(6)
	var b strings.Builder
	fmt.Fprintf(&b, "Prior conversation %s (%d tokens). Recent history, newest first:\n", s.ID, trigger.Tokens)
	for i := len(history) - 1; i >= 0 && b.Len() < limit; i-- {
		fmt.Fprintf(&b, "%s: %s\n", history[i].Role, limitHandoff(history[i].Content, limit/3))
	}
	return limitHandoff(b.String(), limit)
}

func recordAutoRotateFailure(state *interactiveState, err error) {
	state.mu.Lock()
	state.lastAutoRotateAttemptAt = time.Now()
	state.mu.Unlock()
	slog.Warn("automatic rotation failed, keeping source", "error", err)
}

func (e *Engine) commitAutoRotation(sm *SessionManager, old *Session, state *interactiveState, key string, op RotationOperation, trigger *autoRotateTrigger, oldAS AgentSession, agent Agent, cfg AutoRotateConfig) (fresh *Session, sourceClosed bool) {
	state.mu.Lock()
	p, rc, workspace := state.platform, state.replyCtx, state.workspaceDir
	state.mu.Unlock()
	fail := func(status string, err error) (*Session, bool) {
		if saveErr := sm.FinishRotation(op.RequestID, status, err.Error()); saveErr != nil {
			slog.Error("auto rotation receipt", "error", saveErr)
		}
		if status == "FAILED" {
			recordAutoRotateFailure(state, err)
		}
		return nil, sourceClosed
	}
	// Called with rotationMu held, including the final check and publication.
	valid := func() bool {
		current, ok := sm.PendingRotation(op.SessionKey, old.ID)
		return ok && current.RequestID == op.RequestID && e.ctx.Err() == nil && !state.isStopped() &&
			e.rotationGeneration[key] == trigger.Generation && e.rotationLifecycle[op.SessionKey] == 0 && !e.pushInProgress(key, old)
	}
	e.rotationMu.Lock()
	ready := valid()
	e.rotationMu.Unlock()
	if !ready {
		return fail("CANCELLED", ErrRotationStale)
	}
	sourceClosed = true // Close owns this process even if it times out.
	err := e.closeRotationSource(oldAS, op.RequestID)
	rememberRotationSource(state, old, oldAS, agent)
	e.rotationMu.Lock()
	if !valid() {
		e.rotationMu.Unlock()
		return fail("CANCELLED", ErrRotationStale)
	}
	if err != nil {
		e.rotationMu.Unlock()
		return fail("FAILED", err)
	}
	fresh, err = sm.CommitRotation(op)
	if err != nil {
		e.rotationMu.Unlock()
		return fail("FAILED", err)
	}
	// CommitRotation publishes fresh with busy=true. Retain that reservation
	// through FIFO migration and the optional notice, without starting a turn.
	next := &interactiveState{agent: agent, platform: p, replyCtx: rc, workspaceDir: workspace,
		rotationRecovery: true, eventsNeedResync: true, logicalSessionID: fresh.ID, rotationRouteKey: op.SessionKey}
	e.publishRotationState(key, state, next)
	e.rotationMu.Unlock()
	if !cfg.SilentNotice && p != nil {
		if err := p.Send(e.ctx, rc, e.i18n.Tf(MsgAutoRotateSwitched, fresh.ID, trigger.Tokens/1000)); err != nil {
			slog.Warn("auto rotation notice", "error", err)
		}
	}
	slog.Info("auto-rotate committed", "source", old.ID, "target", fresh.ID, "context_tokens", trigger.Tokens, "request_id", op.RequestID)
	return fresh, sourceClosed
}

// A normal message queued behind a goal can be the first input eligible for
// the handoff. Keep its stored user text separate from the recovery prompt.
func (e *Engine) queuedPrompt(session *Session, q queuedMessage) (string, bool) {
	prompt := e.buildSenderPrompt(q.content, q.userID, q.userName, q.msgPlatform, q.msgSessionKey, q.channelKey)
	if first := session.FirstInput(); !q.goalObjective && first.isPrefixHandoff() && first.State == "pending" {
		return first.Text + "\n\n" + prompt, true
	}
	return prompt, false
}

func (sm *SessionManager) sendQueuedInput(session *Session, state *interactiveState, as AgentSession, q queuedMessage, prompt string, handoff bool) error {
	if handoff {
		if err := sm.SetFirstInputState(session, "in_flight"); err != nil {
			return err
		}
	}
	err := sendForegroundMessage(state, as, prompt, q.messageID, q.images, q.files)
	if handoff {
		return sm.finishFirstInput(session, err)
	}
	return err
}

// Both foreground and queued sends use the same durable receipt policy.
func (sm *SessionManager) finishFirstInput(session *Session, sendErr error) error {
	first := session.FirstInput()
	if first == nil || first.State != "in_flight" {
		return sendErr
	}
	receipt := "accepted"
	if sendErr != nil {
		receipt = "uncertain"
		if first.isPrefixHandoff() {
			receipt = "pending"
		}
	}
	if err := sm.SetFirstInputState(session, receipt); err != nil {
		slog.Error("rotation outbox receipt failed", "session", session.ID, "error", err)
		if sendErr == nil {
			return err
		}
	}
	return sendErr
}

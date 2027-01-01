package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

var ErrRotationNativeBusy = errors.New("session new refused: native work remains")

type rotationTurnOutcome struct{ Complete, Delivered bool }

// ForceStopper is implemented by agent sessions that can be terminated without
// waiting for a graceful exit. Rotation only uses it after the source turn has
// completed and graceful close did not finish in time.
type ForceStopper interface{ ForceStop() error }

// Rotation waits this long for a graceful close, then force-stops the source
// process and waits rotationForceWait for it to exit. Variables for tests.
var (
	rotationCloseWait = 30 * time.Second
	rotationForceWait = 15 * time.Second
)

// rotationTurnStallTimeout: a foreground turn that produces no events for this
// long while a session switch is pending is ended (like the general event idle
// timeout), so the switch converges to FAILED/committed instead of staying
// SCHEDULED until the much longer event idle timeout. Atomic so tests can
// shorten it while engine goroutines from other turns are still running.
var rotationTurnStallTimeout atomic.Int64

func init() { rotationTurnStallTimeout.Store(int64(10 * time.Minute)) }

// SetRotationAlertCommand runs argv (no shell) whenever a session switch fails,
// with CC_PROJECT, CC_SESSION_KEY, CC_ROTATION_REQUEST_ID and CC_ALERT_TEXT in
// the environment. It lets deployments post the alert through another bot
// identity so that agents in the group actually see it.
func (e *Engine) SetRotationAlertCommand(argv []string) {
	if len(argv) == 0 {
		e.rotationAlert = nil
		return
	}
	argv = append([]string(nil), argv...)
	e.rotationAlert = func(sessionKey, text string) {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
			cmd.Env = append(os.Environ(), "CC_PROJECT="+e.name, "CC_SESSION_KEY="+sessionKey, "CC_ALERT_TEXT="+text)
			out, err := cmd.CombinedOutput()
			if err != nil {
				slog.Error("rotation alert command failed", "session", sessionKey, "error", err, "output", strings.TrimSpace(string(out)))
				return
			}
			slog.Info("rotation alert command sent", "session", sessionKey)
		}()
	}
}

// reportRotationFailure makes a failed switch visible and wakes the retained
// source conversation: a plain notice in the chat (retried once), the optional
// alert command, and a wake-up message queued at the front of the source FIFO
// so the agent continues instead of waiting for a handoff that never arrives.
func (e *Engine) reportRotationFailure(state *interactiveState, ccKey string, op RotationOperation, reason string) {
	text := e.i18n.Tf(MsgRotationFailed, reason)
	state.mu.Lock()
	p, rc := state.platform, state.replyCtx
	state.mu.Unlock()
	if p != nil {
		if err := p.Send(e.ctx, rc, text); err != nil {
			slog.Error("rotation failure notice failed; retrying", "request_id", op.RequestID, "error", err)
			if err := p.Send(e.ctx, rc, text); err != nil {
				slog.Error("rotation failure notice retry failed", "request_id", op.RequestID, "error", err)
			}
		}
	}
	if e.rotationAlert != nil {
		e.rotationAlert(ccKey, fmt.Sprintf("[cc-connect %s] %s (session=%s request_id=%s)", e.name, text, ccKey, op.RequestID))
	}
	wake := fmt.Sprintf("[cc-connect] session switch failed (request_id=%s): %s. Your current conversation was kept and the handoff was NOT delivered to a new session. Continue the work here; run `cc-connect session new --handoff` again if you still need a fresh session.\n[cc-connect] 会话切换失败（request_id=%s）：%s。当前会话已保留，交接没有投递到新会话。请在本会话继续工作；仍需换新就重新执行 cc-connect session new --handoff。", op.RequestID, reason, op.RequestID, reason)
	state.mu.Lock()
	if !state.stopped {
		q := queuedMessage{platform: p, replyCtx: rc, content: wake, msgSessionKey: ccKey}
		if p != nil {
			q.msgPlatform = p.Name()
		}
		state.pendingMessages = append([]queuedMessage{q}, state.pendingMessages...)
	}
	state.mu.Unlock()
	slog.Warn("rotation failure reported; source conversation will be woken", "request_id", op.RequestID, "session", ccKey, "reason", reason)
}

// FreshSessionValidator rejects CLI arguments that could override a fresh start.
type FreshSessionValidator interface{ ValidateFreshSession() error }

type RotateRequest struct {
	Lazy              bool   `json:"lazy,omitempty"`
	Project           string `json:"project"`
	SessionKey        string `json:"session_key"`
	ExpectedSessionID string `json:"expected_session_id"`
	ExpectedScope     string `json:"expected_scope,omitempty"`
	RequestID         string `json:"request_id"`
	Name              string `json:"name,omitempty"`
	Handoff           string `json:"handoff"`
}

func rotationSessionKey(key string) string {
	// Workspace interactive keys use an absolute path prefix; platform keys do not.
	if strings.HasPrefix(key, "/") {
		if i := strings.Index(key, ":"); i >= 0 {
			return key[i+1:]
		}
	}
	return key
}

func (e *Engine) injectRotationEnv(agent Agent, key, logicalID, scope string) {
	inj, ok := agent.(SessionEnvInjector)
	if !ok {
		return
	}
	env := []string{"CC_PROJECT=" + e.name, "CC_SESSION_KEY=" + key, "CC_SESSION_ID=" + logicalID, "CC_SESSION_SCOPE=" + scope}
	if e.dataDir != "" {
		env = append(env, "CC_DATA_DIR="+e.dataDir)
	}
	if exe, err := os.Executable(); err == nil {
		env = append(env, "PATH="+filepath.Dir(exe)+string(filepath.ListSeparator)+os.Getenv("PATH"))
	}
	inj.SetSessionEnv(env)
}

func (e *Engine) ScheduleRotation(req RotateRequest) (RotationOperation, error) {
	if strings.TrimSpace(req.Handoff) == "" || len(req.Handoff) > 65536 || req.RequestID == "" || req.ExpectedSessionID == "" || req.SessionKey == "" {
		return RotationOperation{}, fmt.Errorf("session_key, expected_session_id, request_id and nonempty handoff (max 64 KiB) required")
	}
	agent, sm := e.sessionContextForKey(req.SessionKey)
	if req.ExpectedScope != "" && req.ExpectedScope != sm.RotationScope() {
		return RotationOperation{}, ErrRotationStale
	}
	if prior, err := sm.Rotation(req.RequestID); err == nil {
		if prior.AutoHandoff || prior.Lazy != req.Lazy || prior.SessionKey != req.SessionKey || prior.SourceID != req.ExpectedSessionID || prior.Name != req.Name || prior.Handoff != req.Handoff {
			return RotationOperation{}, ErrRotationStale
		}
		return prior, nil
	}
	old := sm.LookupActive(req.SessionKey)
	if old == nil {
		return RotationOperation{}, ErrRotationNotFound
	}
	target, err := e.resolveSendTarget(req.SessionKey, false)
	if err != nil {
		return RotationOperation{}, err
	}
	if target.platform == nil {
		return RotationOperation{}, fmt.Errorf("no reply route for session")
	}
	if v, ok := agent.(FreshSessionValidator); ok {
		if err := v.ValidateFreshSession(); err != nil {
			return RotationOperation{}, err
		}
	}
	key := e.interactiveKeyForSessionKey(req.SessionKey)
	unlockWork, workErr := e.rotationWorkGate(key, false)
	if workErr != nil {
		return RotationOperation{}, workErr
	}
	workGateHeld := true
	defer func() {
		if workGateHeld {
			unlockWork()
		}
	}()
	e.rotationMu.Lock()
	if e.rotationLifecycle[req.SessionKey] > 0 || e.pushInProgress(key, old) {
		e.rotationMu.Unlock()
		return RotationOperation{}, ErrRotationStale
	}
	op, err := sm.PrepareRotationWithLazy(req.SessionKey, req.ExpectedSessionID, req.RequestID, req.Name, req.Handoff, req.Lazy)
	if err != nil || op.Status != "SCHEDULED" {
		e.rotationMu.Unlock()
		return op, err
	}
	// A manual registration supersedes even an in-progress automatic summary.
	e.interactiveMu.Lock()
	if state := e.interactiveStates[key]; state != nil {
		state.mu.Lock()
		state.cancelAutoRotateLocked()
		state.mu.Unlock()
	}
	e.interactiveMu.Unlock()
	locked := old.TryLock()
	// Coordinate the native completion worker with relinquishing this reservation.
	nativeWaiting := locked && e.nativeDeliveryOutstanding(req.SessionKey)
	if nativeWaiting {
		old.UnlockWithoutUpdate()
	}
	e.rotationMu.Unlock()
	unlockWork()
	workGateHeld = false
	if !locked || nativeWaiting {
		return op, nil
	}
	return e.dispatchReservedRotation(old, sm, key, req.SessionKey, op, target)
}

func (e *Engine) dispatchReservedRotation(old *Session, sm *SessionManager, key, route string, op RotationOperation, target sendTarget) (RotationOperation, error) {
	defer e.releaseRotationReservation(old, sm, key)
	agent, _ := e.sessionContextForKey(route)
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	if state == nil || state.replaceablePushSeal() {
		// A completed /push cancellation retained only a reply route. The
		// new reservation must accept arrivals and a failure wake-up.
		next := &interactiveState{platform: target.platform, replyCtx: target.replyCtx, agent: agent, rotationRouteKey: route, logicalSessionID: old.ID}
		if state != nil {
			state.mu.Lock()
			next.workspaceDir = state.workspaceDir
			state.mu.Unlock()
		}
		state = next
		e.interactiveStates[key] = state
	}
	e.interactiveMu.Unlock()
	_, err := e.runLatestRotation(state, old, sm, key, route, op)
	if err != nil && err != ErrRotationStale {
		slog.Error("session rotation failed", "request_id", op.RequestID, "error", err)
		e.reportRotationFailure(state, route, op, err.Error())
	}
	updated, _ := sm.Rotation(op.RequestID)
	return updated, err
}

// Called only by the foreground owner after its event loop has returned.
func (e *Engine) finishScheduledRotation(state *interactiveState, old *Session, sm *SessionManager, key, workspace, ccKey string) bool {
	if ccKey == "" {
		ccKey = rotationSessionKey(key)
	}
	op, ok := sm.PendingRotation(ccKey, old.ID)
	if !ok {
		return false
	}
	state.mu.Lock()
	outcome := state.rotationOutcome
	state.mu.Unlock()
	if !outcome.Complete || !outcome.Delivered {
		reason := "turn or final reply delivery was not confirmed; old conversation retained"
		if err := sm.FinishRotation(op.RequestID, "FAILED", reason); err != nil {
			slog.Error("rotation failure receipt", "error", err)
		}
		e.reportRotationFailure(state, ccKey, op, reason)
		return false
	}
	committed, err := e.runLatestRotation(state, old, sm, key, ccKey, op)

	if err != nil {
		slog.Error("session rotation failed", "request_id", op.RequestID, "error", err)
		e.reportRotationFailure(state, ccKey, op, err.Error())
	}
	return committed
}

func (e *Engine) performRotation(state *interactiveState, old *Session, sm *SessionManager, key, ccKey string, op RotationOperation) (bool, error) {
	e.rotationMu.Lock()
	if e.rotationWorkers == nil {
		e.rotationWorkers = make(map[string]bool)
	}
	if e.rotationWorkers[key] {
		e.rotationMu.Unlock()
		err := fmt.Errorf("another rotation is finalizing; source conversation retained")
		if saveErr := sm.FinishRotation(op.RequestID, "FAILED", err.Error()); saveErr != nil {
			slog.Error("rotation failure receipt", "error", saveErr)
		}
		return false, err
	}
	e.rotationWorkers[key] = true
	if e.rotationGeneration == nil {
		e.rotationGeneration = make(map[string]uint64)
	}
	generation := e.rotationGeneration[key]
	e.rotationMu.Unlock()
	var lazyFresh *Session
	defer func() {
		e.rotationMu.Lock()
		delete(e.rotationWorkers, key)
		e.rotationMu.Unlock()
		if lazyFresh != nil {
			e.releaseRotationReservation(lazyFresh, sm, key)
		}
		e.topicIdle(ccKey)
	}()
	fail := func(err error) (bool, error) {
		if saveErr := sm.FinishRotation(op.RequestID, "FAILED", err.Error()); saveErr != nil {
			slog.Error("rotation failure receipt", "error", saveErr)
		}
		e.rotationMu.Lock()
		if e.rotationGeneration[key] == generation && sm.LookupActive(ccKey) == old {
			e.interactiveMu.Lock()
			if e.interactiveStates[key] == state {
				state.mu.Lock()
				if state.agentSession == nil || !state.agentSession.Alive() {
					state.agentSession = nil
					state.rotationRecovery = true
					state.eventsNeedResync = true
				}
				state.mu.Unlock()
			}
			e.interactiveMu.Unlock()
		}
		e.rotationMu.Unlock()
		return false, err
	}
	unlockWork, workErr := e.rotationWorkStateGate(state, true)
	if workErr != nil {
		return fail(workErr)
	}
	unlockWork()
	defer func() { state.mu.Lock(); state.rotationFinalizing = false; state.mu.Unlock() }()
	e.stopUnsolicitedReader(state)
	state.mu.Lock()
	agent := state.agent
	p := state.platform
	rc := state.replyCtx
	workspace := state.workspaceDir
	oldAS := state.agentSession
	state.midTurnReady = false
	state.mu.Unlock()
	if agent == nil {
		agent, _ = e.sessionContextForKey(ccKey)
	}
	if e.ctx.Err() != nil {
		return fail(e.ctx.Err())
	}
	var candidate AgentSession
	if !op.Lazy {
		// Startup is preparatory: no input is sent and the old durable mapping stays intact.
		e.sessionSpawnMu.Lock()
		restoreActiveProviderFromSession(agent, old)
		if injector, ok := agent.(PlatformPromptInjector); ok {
			prompt := ""
			if provider, ok := p.(FormattingInstructionProvider); ok {
				prompt = provider.FormattingInstructions()
			}
			injector.SetPlatformPrompt(prompt)
		}
		e.injectRotationEnv(agent, ccKey, op.TargetID, sm.RotationScope())
		var err error
		candidate, err = agent.StartSession(e.ctx, "")
		e.sessionSpawnMu.Unlock()
		if err != nil {
			return fail(fmt.Errorf("prepare fresh session: %w", err))
		}
	}
	discard := func() {
		if candidate == nil {
			return
		}
		if err := candidate.Close(); err != nil {
			slog.Warn("close unused rotation candidate", "error", err)
		}
	}
	current, ok := sm.PendingRotation(ccKey, old.ID)
	if !ok || current.RequestID != op.RequestID {
		discard()
		return false, nil
	} // latest registration wins
	if err := e.closeRotationSource(oldAS, op.RequestID); err != nil {
		discard()
		return fail(err)
	}
	rememberRotationSource(state, old, oldAS, agent)
	e.rotationMu.Lock()
	if e.rotationGeneration[key] != generation {
		e.rotationMu.Unlock()
		discard()
		return false, nil
	}
	fresh, err := sm.CommitRotation(op)
	if err != nil {
		e.rotationMu.Unlock()
		discard()
		return fail(err)
	}
	if op.Lazy {
		newState := &interactiveState{agent: agent, platform: p, replyCtx: rc, workspaceDir: workspace, rotationRecovery: true, eventsNeedResync: true, logicalSessionID: fresh.ID, rotationRouteKey: ccKey}
		e.publishRotationState(key, state, newState)
		e.rotationMu.Unlock()
		lazyFresh = fresh
		if p != nil && rc != nil {
			if err := p.Send(e.ctx, rc, e.i18n.Tf(MsgRotationSwitchedLazy, fresh.ID)); err != nil {
				slog.Warn("lazy rotation notice failed", "request_id", op.RequestID, "error", err)
			}
		}
		return true, nil
	}
	if id := candidate.CurrentSessionID(); id != "" {
		fresh.SetAgentSessionID(id, agent.Name())
		if op.Name != "" {
			sm.SetSessionName(id, op.Name)
		}
		if err := sm.SaveError(); err != nil {
			slog.Error("save prepared backend id", "error", err)
		}
	}
	// Keep the candidate locked until its handoff turn starts; migrate the FIFO
	// under the same locks used by the normal busy-message path.
	fresh.TryLock()
	newState := &interactiveState{agentSession: candidate, agent: agent, platform: p, replyCtx: rc, workspaceDir: workspace,
		eventsNeedResync: true, rotationCandidate: true, logicalSessionID: fresh.ID, rotationRouteKey: ccKey}
	e.publishRotationState(key, state, newState)
	e.rotationMu.Unlock()
	if err := p.Send(e.ctx, rc, e.i18n.Tf(MsgRotationSwitched, fresh.ID)); err != nil {
		slog.Warn("rotation visible notice failed", "request_id", op.RequestID, "error", err)
	}
	slog.Info("session rotation committed", "source", old.ID, "target", fresh.ID, "request_id", op.RequestID, "revision", op.Revision)
	go e.processInteractiveMessageWith(p, &Message{SessionKey: ccKey, Platform: p.Name(), Content: op.Handoff, ReplyCtx: rc, rotationState: newState}, fresh, agent, sm, key, workspace, ccKey)
	return true, nil
}

func (e *Engine) closeRotationSource(oldAS AgentSession, requestID string) error {
	var err error
	// Close the quiescent old process before publishing the candidate. The logical
	// source remains resumable if close/commit fails.
	if oldAS != nil && oldAS.Alive() {
		closed := make(chan error, 1)
		go func() { closed <- oldAS.Close() }()
		select {
		case err = <-closed:
		case <-time.After(rotationCloseWait):
			err = fmt.Errorf("old session close timed out")
		case <-e.ctx.Done():
			err = e.ctx.Err()
		}
		// The source turn is complete, so a process that ignores stdin EOF
		// (background tasks, slow hooks) is force-stopped instead of aborting
		// the switch while Close keeps killing it in the background anyway.
		if fs, ok := oldAS.(ForceStopper); ok && err != nil && e.ctx.Err() == nil {
			slog.Warn("rotation: old session did not exit after stdin close; force stopping", "request_id", requestID, "wait", rotationCloseWait)
			go func() {
				if ferr := fs.ForceStop(); ferr != nil {
					slog.Warn("rotation: force stop", "request_id", requestID, "error", ferr)
				}
			}()
			select {
			case err = <-closed:
			case <-time.After(rotationForceWait):
				err = fmt.Errorf("old session close timed out (also after force stop)")
			case <-e.ctx.Done():
				err = e.ctx.Err()
			}
		}
		if err != nil {
			return fmt.Errorf("close source session: %w", err)
		}
	}
	return nil
}

func rememberRotationSource(state *interactiveState, old *Session, oldAS AgentSession, agent Agent) {
	state.mu.Lock()
	same := state.logicalSessionID == old.ID
	state.mu.Unlock()
	if oldAS != nil && same && agent != nil {
		if latest := oldAS.CurrentSessionID(); latest != "" {
			old.SetAgentSessionID(latest, agent.Name())
		}
	}
}

// Caller holds rotationMu and both logical reservations. Queue arrivals use
// the same interactiveMu -> state.mu order during publication.
func (e *Engine) publishRotationState(key string, state, newState *interactiveState) {
	e.interactiveMu.Lock()
	state.mu.Lock()
	newState.goalSeq = state.goalSeq
	newState.pendingMessages = state.pendingMessages
	newState.lastCompletedUserMessageTimeMs = state.lastCompletedUserMessageTimeMs
	state.pendingMessages = nil
	state.stopped = true
	state.agentSession = nil
	if state.agentSessionIdleCancel != nil {
		state.agentSessionIdleCancel()
		state.agentSessionIdleCancel = nil
	}
	state.mu.Unlock()
	e.interactiveStates[key] = newState
	e.interactiveMu.Unlock()
}

// cancelScheduledRotation is the lifecycle gate shared with commit/publication.
func (e *Engine) cancelScheduledRotation(key, reason string) {
	e.cancelRotationForRoute(key, reason, "")
}

// A caller that has already detached its matched state supplies its route.
// Never rediscover the state by key: that could cancel a successor's timer.
func (e *Engine) cancelRotationForRoute(key, reason, route string) {
	e.rotationMu.Lock()
	if e.rotationGeneration == nil {
		e.rotationGeneration = make(map[string]uint64)
	}
	e.rotationGeneration[key]++
	if route == "" {
		route = rotationSessionKey(key)
		e.interactiveMu.Lock()
		if state := e.interactiveStates[key]; state != nil {
			state.mu.Lock()
			state.cancelAutoRotateLocked()
			if state.rotationRouteKey != "" {
				route = state.rotationRouteKey
			}
			state.mu.Unlock()
		}
		e.interactiveMu.Unlock()
	}
	e.rotationMu.Unlock()
	_, sm := e.sessionContextForKey(route)
	if err := sm.CancelRotations(route, reason); err != nil {
		slog.Error("cancel session rotation", "error", err)
	}
}

// runLatestRotation serializes replacement requests even when the original call
// started while idle (there may be no later foreground turn to wake a retry).
func (e *Engine) runLatestRotation(state *interactiveState, old *Session, sm *SessionManager, key, ccKey string, op RotationOperation) (bool, error) {
	for {
		committed, err := e.performRotation(state, old, sm, key, ccKey, op)
		if committed || (err != nil && err != ErrRotationStale) {
			return committed, err
		}
		next, ok := sm.PendingRotation(ccKey, old.ID)
		if !ok || next.RequestID == op.RequestID {
			return false, err
		}
		op = next
		e.interactiveMu.Lock()
		if current := e.interactiveStates[key]; current != nil {
			state = current
		}
		e.interactiveMu.Unlock()
	}
}

// processRotationFailureQueue takes the caller's existing session reservation.
// It reuses the normal startup/reader/idle/queue path and never sends the failed
// replacement handoff to the source conversation.
func (e *Engine) processRotationFailureQueue(state *interactiveState, session *Session, sm *SessionManager, key string) bool {
	e.rotationMu.Lock()
	if _, pending := sm.PendingRotation(sm.KeyForSession(session.ID), session.ID); pending {
		e.rotationMu.Unlock()
		return false // releaseRotationReservation will pick up the new request.
	}
	return e.processRotationFailureQueueLocked(state, session, sm, key)
}

// Takes ownership of rotationMu and releases it before any backend work.
func (e *Engine) processRotationFailureQueueLocked(state *interactiveState, session *Session, sm *SessionManager, key string) bool {
	if sm.LookupActive(sm.KeyForSession(session.ID)) != session {
		e.rotationMu.Unlock()
		return false
	}
	state.mu.Lock()
	if state.stopped || len(state.pendingMessages) == 0 {
		state.mu.Unlock()
		e.rotationMu.Unlock()
		return false
	}
	q := state.pendingMessages[0]
	state.pendingMessages = state.pendingMessages[1:]
	state.rotationRecovery = false
	agent := state.agent
	workspace := state.workspaceDir
	state.mu.Unlock()
	e.rotationMu.Unlock()
	if agent == nil {
		agent, _ = e.sessionContextForKey(sm.KeyForSession(session.ID))
	}
	msg := &Message{Platform: q.msgPlatform, SessionKey: q.msgSessionKey, ChannelKey: q.channelKey, UserID: q.userID, UserName: q.userName,
		Content: q.content, goalObjective: q.goalObjective, goalAuto: q.goalAuto, topicGoalSet: q.topicGoalSet, topicGoalGeneration: q.topicGoalGeneration, MessageID: q.messageID, Images: q.images, Files: q.files, FromVoice: q.fromVoice, UserMessageTimeMs: q.userMessageTimeMs, ReplyCtx: q.replyCtx}
	if msg.SessionKey == "" {
		msg.SessionKey = sm.KeyForSession(session.ID)
	}
	e.processInteractiveMessageWith(q.platform, msg, session, agent, sm, key, workspace, msg.SessionKey)
	return true
}

// releaseRotationReservation closes the queue/unlock race for idle API callers
// and cancelled internal deliveries. Pending swaps retain priority over FIFO.
func (e *Engine) releaseRotationReservation(session *Session, sm *SessionManager, key string) {
	e.rotationMu.Lock()
	route := sm.KeyForSession(session.ID)
	if e.ctx.Err() != nil || sm.LookupActive(route) != session {
		session.Unlock()
		e.rotationMu.Unlock()
		return
	}
	op, pending := sm.PendingRotation(route, session.ID)
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	hasQueue := false
	if state != nil {
		state.mu.Lock()
		hasQueue = !state.stopped && len(state.pendingMessages) > 0
		state.mu.Unlock()
	}
	if pending {
		e.interactiveMu.Unlock()
		e.rotationMu.Unlock()
		go func() {
			target, err := e.resolveSendTarget(route, false)
			if err != nil || target.platform == nil {
				reason := "reply route unavailable"
				if err != nil {
					reason = err.Error()
				}
				if saveErr := sm.FinishRotation(op.RequestID, "FAILED", reason); saveErr != nil {
					slog.Error("rotation failure receipt", "error", saveErr)
				}
				e.releaseRotationReservation(session, sm, key)
				return
			}
			if _, err := e.dispatchReservedRotation(session, sm, key, route, op, target); err != nil {
				slog.Error("deferred rotation failed", "error", err)
			}
		}()
		return
	}
	if hasQueue {
		e.interactiveMu.Unlock()
		e.rotationMu.Unlock()
		go func() {
			if !e.processRotationFailureQueue(state, session, sm, key) {
				e.releaseRotationReservation(session, sm, key)
			}
		}()
		return
	}
	session.Unlock()
	e.interactiveMu.Unlock()
	e.rotationMu.Unlock()
}

func (e *Engine) beginRotationLifecycle(route string) func() {
	done := e.reserveRotationLifecycle(route)
	e.cancelScheduledRotation(e.interactiveKeyForSessionKey(route), "manual lifecycle command")
	return done
}

// A conditional recall must match the current turn before cancelling any switch.
func (e *Engine) reserveRotationLifecycle(route string) func() {
	e.rotationMu.Lock()
	if e.rotationLifecycle == nil {
		e.rotationLifecycle = make(map[string]int)
	}
	e.rotationLifecycle[route]++
	e.rotationMu.Unlock()
	return func() { e.rotationMu.Lock(); e.rotationLifecycle[route]--; e.rotationMu.Unlock() }
}

func (e *Engine) rotationMessageKey(key string) string {
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	if state := e.interactiveStates[key]; state != nil {
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.rotationRouteKey != "" {
			return state.rotationRouteKey
		}
	}
	return rotationSessionKey(key)
}

// Lock order matches sendQueuedGoal: goalControlMu -> deferredMu -> state.mu.
// No backend RPC, close or platform delivery runs while these gates are held.
func (e *Engine) rotationWorkGate(key string, finalizing bool) (func(), error) {
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		return func() {}, nil
	}
	return e.rotationWorkStateGate(state, finalizing)
}
func (e *Engine) rotationWorkStateGate(state *interactiveState, finalizing bool) (func(), error) {
	state.goalControlMu.Lock()
	state.deferredMu.Lock()
	unlock := func() { state.deferredMu.Unlock(); state.goalControlMu.Unlock() }
	state.mu.Lock()
	as, busy := state.agentSession, state.rotationFinalizing
	state.mu.Unlock()
	var err error
	// Registration may supersede a candidate while it is being prepared.
	// Only a second finalizer is rejected; native writes remain gated.
	if busy && finalizing {
		err = fmt.Errorf("session rotation is already finalizing")
	}
	if as != nil && as.Alive() {
		if gc, ok := as.(GoalController); ok && gc.GetGoal().Active() {
			err = fmt.Errorf("%w: goal is active; clear it before rotating", ErrRotationNativeBusy)
		}
		if q, ok := as.(DeferredMessageSender); ok && q.PendingMidTurnMessages() > 0 {
			err = fmt.Errorf("%w: deferred input is queued or being delivered", ErrRotationNativeBusy)
		}
	}
	if err != nil {
		unlock()
		return func() {}, err
	}
	if finalizing {
		state.mu.Lock()
		state.rotationFinalizing = true
		state.mu.Unlock()
	}
	return unlock, nil
}
func (e *Engine) sendGoalForState(state *interactiveState, as AgentSession, objective string, p Platform, rc any) error {
	state.mu.Lock()
	finalizing := state.rotationFinalizing
	state.mu.Unlock()
	if finalizing {
		return fmt.Errorf("session rotation is finalizing; goal was not started")
	}
	return e.sendGoal(as, objective, p, rc)
}

func (e *Engine) nativeDeliveryOutstanding(route string) bool {
	key := e.interactiveKeyForSessionKey(route)
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		return false
	}
	state.mu.Lock()
	as, w := state.agentSession, state.topicWork
	state.mu.Unlock()
	return as != nil && as.Alive() && (agentTurnRunning(as) || (w != nil && w.as == as && w.deliveryOutstanding()))
}
func (e *Engine) finishNativeRotation(state *interactiveState, session *Session, sm *SessionManager, key string, complete, delivered bool) {
	route := rotationSessionKey(key)
	if _, ok := sm.PendingRotation(route, session.ID); !ok {
		return
	}
	state.mu.Lock()
	state.rotationOutcome = rotationTurnOutcome{Complete: complete, Delivered: delivered}
	state.mu.Unlock()
	go func() {
		e.rotationMu.Lock()
		current := sm.LookupActive(route) == session && session.TryLock()
		e.rotationMu.Unlock()
		if !current {
			return
		}
		defer e.releaseRotationReservation(session, sm, key)
		e.finishScheduledRotation(state, session, sm, key, "", route)
	}()
}

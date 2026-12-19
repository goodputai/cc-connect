package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type queueTurnRequest struct {
	ItemID         string        `json:"item_id"`
	Attempt        string        `json:"attempt,omitempty"`
	Project        string        `json:"project"`
	SessionKey     string        `json:"session_key"`
	NewSession     bool          `json:"new_session"`
	Prompt         string        `json:"prompt"`
	Visible        bool          `json:"visible,omitempty"`
	Mute           bool          `json:"mute,omitempty"`
	DispatchPrompt string        `json:"dispatch_prompt,omitempty"`
	StallAfter     time.Duration `json:"stall_after_ns,omitempty"`
}

type queueTurnReport struct {
	TurnID         string            `json:"turn_id"`
	Attempt        string            `json:"attempt,omitempty"`
	FirstLine      string            `json:"first_line,omitempty"`
	StartedAt      time.Time         `json:"started_at"`
	Status         string            `json:"status,omitempty"`
	Reason         string            `json:"reason,omitempty"`
	Tail           string            `json:"tail,omitempty"`
	ReplyMessageID string            `json:"reply_message_id,omitempty"`
	QueueReceipt   *queueTurnReceipt `json:"queue_receipt,omitempty"`
}

type queueTurnObservation struct {
	once        sync.Once
	mu          sync.Mutex
	replyID     string
	ended       chan queueTurnReport
	lastEventAt time.Time
	stallAfter  time.Duration
	stopStarted bool
	finished    bool
}

func (o *queueTurnObservation) recordEvent(at time.Time) {
	o.mu.Lock()
	o.lastEventAt = at
	o.mu.Unlock()
}

func (o *queueTurnObservation) recordReplyID(id string) {
	o.mu.Lock()
	o.replyID = id
	o.mu.Unlock()
}

// The existing wire fields carry this outcome. Upgrade and verify the center
// first: older centers automatically retry unread appends on this report.
// Before rolling back the center, disable executor guards and drain in-flight reports.
const queueReasonToolStepLimit = "tool_step_limit"

// queueFinishStatus classifies the full (untruncated) turn reply on the executor.
func queueFinishStatus(status, reason, content string) (string, string) {
	if status != queueReportDone {
		return status, reason
	}
	if stripped, ok := stripTrailingSilent(content); ok {
		content = stripped
	}
	content = strings.TrimSpace(content)
	if isStandaloneQuotaError(content) {
		if reason = strings.TrimSpace(reason); reason != "" {
			return queueReportFailed, queueReasonQuotaExceeded + ": " + reason
		}
		return queueReportFailed, queueReasonQuotaExceeded
	}
	return queueFinishStatusEmpty(status, reason, content)
}

// queueFinishStatusCenter validates completion reports from older executors on
// the center side without running standalone-quota heuristics on truncated tails.
func queueFinishStatusCenter(status, reason, tail string) (string, string) {
	if status != queueReportDone {
		return status, reason
	}
	if stripped, ok := stripTrailingSilent(tail); ok {
		tail = stripped
	}
	return queueFinishStatusEmpty(status, reason, strings.TrimSpace(tail))
}

func queueFinishStatusEmpty(status, reason, content string) (string, string) {
	if content != "" && !isSilentReply(content) {
		placeholder := false
		for _, translated := range messages[MsgEmptyResponse] {
			if strings.EqualFold(content, translated) {
				placeholder = true
				break
			}
		}
		if !placeholder {
			return status, reason
		}
	}
	if reason = strings.TrimSpace(reason); reason != "" {
		return queueReportFailed, "empty_response: " + reason
	}
	return queueReportFailed, "empty_response"
}

func (o *queueTurnObservation) finish(status, reason, content string) {
	o.once.Do(func() {
		o.mu.Lock()
		id := o.replyID
		o.finished = true
		o.mu.Unlock()
		status, reason := queueFinishStatus(status, reason, content)
		firstLine, _, _ := strings.Cut(content, "\n")
		if !strings.HasPrefix(firstLine, "【阻塞】") {
			firstLine = ""
		}
		o.ended <- queueTurnReport{Status: status, Reason: reason, Tail: finalReplyTail(content),
			FirstLine: strings.TrimSuffix(firstLine, "\r"), ReplyMessageID: id, QueueReceipt: parseQueueReceipt(content)}
	})
}

// QueueReplyTracking is optional. It records the ID returned by the platform
// when a queued turn delivers a reply.
type QueueReplyTracking interface {
	WithQueueReplyTracking(replyCtx any, record func(string)) any
}

type queueExecution struct {
	request     queueTurnRequest
	start       queueTurnReport
	observation *queueTurnObservation
	engine      *Engine
	key         string // guarded by observation.mu
	runDone     chan struct{}
	stopDone    chan struct{}
	steered     map[string]struct{} // guarded by interactiveState.mu
}

type queueTurnReporter func(context.Context, string, string, queueTurnReport) error

type queueExecutor struct {
	api    *APIServer
	ctx    context.Context
	report queueTurnReporter
	halt   func(string) (bool, error)
	mu     sync.Mutex
	items  map[string]*queueExecution
}

func newQueueExecutor(api *APIServer, ctx context.Context, report queueTurnReporter) *queueExecutor {
	return &queueExecutor{api: api, ctx: ctx, report: report, halt: queueGroupHalted, items: make(map[string]*queueExecution)}
}

func queueGroupHalted(sessionKey string) (bool, error) {
	platform, chat, _ := ParseSessionKey(sessionKey)
	if platform != "feishu" || !strings.HasPrefix(chat, "oc_") || len(chat) != 35 ||
		strings.Trim(chat[3:], "0123456789abcdef") != "" {
		return false, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return false, err
	}
	_, err = os.Stat(filepath.Join(home, "agent-share", "state", "halt", chat+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (x *queueExecutor) applySessions(rows []queueSession) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for i := range rows {
		for _, active := range x.items {
			if rows[i].Project == active.request.Project && rows[i].SessionKey == active.request.SessionKey {
				startedAt := active.start.StartedAt
				active.observation.mu.Lock()
				lastEvent := active.observation.lastEventAt
				active.observation.mu.Unlock()
				rows[i].ItemID, rows[i].TurnStartedAt = active.request.ItemID, &startedAt
				rows[i].LastEventAt, rows[i].TurnID = &lastEvent, active.start.TurnID
				if rows[i].State == "idle" || rows[i].State == "starting" {
					// Keep the item visible while its finished report is
					// waiting for a durable acknowledgement from the center.
					rows[i].State, rows[i].TurnSource = "busy", "center"
				}
			}
		}
	}
}

func (x *queueExecutor) accept(req queueTurnRequest) (queueTurnReport, int, error) {
	if req.ItemID == "" || req.Project == "" || req.SessionKey == "" || strings.TrimSpace(req.Prompt) == "" {
		return queueTurnReport{}, http.StatusBadRequest, errors.New("item_id, project, session_key and prompt are required")
	}
	if err := x.ctx.Err(); err != nil {
		return queueTurnReport{}, http.StatusServiceUnavailable, errors.New("executor is stopping")
	}
	halted, err := x.halt(req.SessionKey)
	if err != nil {
		return queueTurnReport{}, http.StatusServiceUnavailable, errors.New("cannot check group stop marker")
	}
	if halted {
		return queueTurnReport{}, http.StatusLocked, errors.New("group is stopped")
	}
	x.api.mu.RLock()
	engine := x.api.engines[req.Project]
	x.api.mu.RUnlock()
	if engine == nil {
		return queueTurnReport{}, http.StatusNotFound, errors.New("session not found")
	}
	agent, manager, expectedWorkspace := engine.sessionContextWithWorkspaceForKey(req.SessionKey)
	expectedKey := req.SessionKey
	if expectedWorkspace != "" {
		expectedKey = expectedWorkspace + ":" + req.SessionKey
	}
	active := manager.LookupActive(req.SessionKey)
	if active == nil {
		return queueTurnReport{}, http.StatusNotFound, errors.New("session not found")
	}
	engine.interactiveMu.Lock()
	target := engine.interactiveStates[expectedKey]
	engine.interactiveMu.Unlock()
	_, platform, replyCtx, err := engine.outboundTargetForState(req.SessionKey, target)
	if err != nil {
		return queueTurnReport{}, http.StatusServiceUnavailable, errors.New("session reply target unavailable")
	}

	binding := engine.snapshotQueueBinding(req.SessionKey)
	x.mu.Lock()
	defer x.mu.Unlock()
	if existing := x.items[req.ItemID]; existing != nil {
		if existing.request != req {
			return queueTurnReport{}, http.StatusConflict, errors.New("item id already assigned")
		}
		return existing.start, http.StatusAccepted, nil
	}
	for _, existing := range x.items {
		if req.Project == existing.request.Project && req.SessionKey == existing.request.SessionKey {
			return queueTurnReport{}, http.StatusConflict, errors.New("session is busy")
		}
	}
	primary, code, err := engine.reserveQueueSession(req, manager, active, platform, replyCtx, expectedKey, expectedWorkspace, binding)
	if err != nil {
		return queueTurnReport{}, code, err
	}
	if req.StallAfter > 0 {
		// The center owns the stall threshold; adopt it for non-queue turns on this executor too.
		engine.queueStallAfter.Store(int64(req.StallAfter))
	}
	start := queueTurnReport{TurnID: "t_" + rand.Text(), Attempt: req.Attempt, StartedAt: time.Now()}
	entry := &queueExecution{
		request: req, start: start, engine: engine,
		observation: &queueTurnObservation{ended: make(chan queueTurnReport, 1), lastEventAt: start.StartedAt, stallAfter: req.StallAfter},
		runDone:     make(chan struct{}), stopDone: make(chan struct{}),
	}
	x.items[req.ItemID] = entry
	go x.run(engine, agent, manager, active, platform, replyCtx, expectedKey, primary, entry)
	return start, http.StatusAccepted, nil
}

// Filesystem refresh, stat and path canonicalization belong outside the
// executor and engine locks. Bind replaces the pointer rather than mutating it.
type queueBindingSnapshot struct {
	forced, channel, usableDir string
	binding                    *WorkspaceBinding
}

func (e *Engine) snapshotQueueBinding(route string) queueBindingSnapshot {
	snap := queueBindingSnapshot{forced: e.sendWorkDirForSession(route)}
	if snap.forced == "" && e.multiWorkspace && e.workspaceBindings != nil {
		snap.channel = extractWorkspaceChannelKey(route)
		b, _, usable := e.lookupEffectiveWorkspaceBinding(snap.channel)
		snap.binding = b
		if usable {
			snap.usableDir = normalizeWorkspacePath(b.Workspace)
		}
	}
	return snap
}

// Check only memory here. If a writer is refreshing or publishing a binding,
// reject this reservation instead of waiting for its disk I/O. An unusable
// shared binding remains registered, but resolution falls through to live/global.
func (e *Engine) queueBindingMatchesLocked(route, expected string, snap queueBindingSnapshot) bool {
	if forced := e.sendWorkDirForSession(route); forced != snap.forced {
		return false
	} else if forced != "" {
		return forced == expected
	}
	m := e.workspaceBindings
	if !e.multiWorkspace || m == nil {
		return expected == ""
	}
	if ch := snap.channel; ch != "" {
		if !m.mu.TryRLock() {
			return false
		}
		b := m.lookupLocked("project:"+e.name, ch)
		if b == nil {
			b = m.lookupLocked(sharedWorkspaceBindingsKey, ch)
		}
		m.mu.RUnlock()
		if b != snap.binding {
			return false
		}
		if snap.usableDir != "" {
			return snap.usableDir == expected
		}
	}
	return e.workspaceFromLiveStateLocked(route) == expected
}

// Reserve and publish the primary queue before launching run. A timer
// that sees Busy must find a queue even if the patrol hasn't started yet.
// accept holds x.mu; lifecycle commands take rotationMu before interactiveMu.
func (e *Engine) reserveQueueSession(req queueTurnRequest, manager *SessionManager, active *Session, p Platform, replyCtx any, key, expectedWorkspace string, binding queueBindingSnapshot) (*interactiveState, int, error) {
	var deadBackend AgentSession
	var idleCancel context.CancelFunc
	defer func() {
		if idleCancel != nil {
			idleCancel()
		}
		if deadBackend != nil {
			go e.closeAgentSessionWithTimeout(key, deadBackend)
		}
	}()
	e.rotationMu.Lock()
	defer e.rotationMu.Unlock()
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	if !active.TryLock() {
		return nil, http.StatusConflict, errors.New("session is busy")
	}
	if e.drainCanceled() {
		active.UnlockWithoutUpdate()
		return nil, http.StatusServiceUnavailable, errors.New("engine is stopping")
	}
	if e.rotationLifecycle[req.SessionKey] > 0 || manager.LookupActive(req.SessionKey) != active {
		active.UnlockWithoutUpdate()
		return nil, http.StatusConflict, errors.New("active session changed")
	}
	// An ambiguous rotation outbox cannot consume a new main turn.
	// Do not advertise a queue whose first input must be refused.
	if first := active.FirstInput(); first != nil && first.State != "pending" && first.State != "accepted" {
		active.UnlockWithoutUpdate()
		return nil, http.StatusConflict, errors.New("session rotation receipt is uncertain")
	}
	if !e.queueBindingMatchesLocked(req.SessionKey, expectedWorkspace, binding) || (expectedWorkspace == "" && manager != e.sessions) {
		active.UnlockWithoutUpdate()
		return nil, http.StatusConflict, errors.New("session workspace changed")
	}
	state := e.interactiveStates[key]
	if state == nil {
		e.ensureInteractiveStateForQueueingLocked(key, p, replyCtx, active)
		state = e.interactiveStates[key]
		return state, http.StatusAccepted, nil
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.hasActiveTakeoverLocked(active) {
		active.UnlockWithoutUpdate()
		return nil, http.StatusConflict, errors.New("primary session is changing")
	}
	crossSession := state.logicalSessionID != "" && state.logicalSessionID != active.ID
	if crossSession {
		if state.stopped || state.hasInFlightLifecycleOpLocked() ||
			state.logicalSession == nil || state.hasCrossSessionActivityLocked() {
			active.UnlockWithoutUpdate()
			return nil, http.StatusConflict, errors.New("primary session is changing")
		}
		if state.agentSession != nil && state.agentSession.Alive() {
			// An idle warm backend is handed over through the same takeover
			// protocol as plain input: x.run (outside x.mu) recycles the old
			// process synchronously before the new turn starts.
			state.takeoverSession = active
			idleCancel = state.agentSessionIdleCancel
			state.agentSessionIdleCancel = nil
			state.agentSessionIdleToken = 0
			return state, http.StatusAccepted, nil
		}
		// No usable warm backend for the replacement session (cold shell or
		// dead backend): fence the old state, signal its reader without
		// waiting, detach its dead backend for out-of-lock cleanup, and start
		// the new session on a clean placeholder.
		e.fenceInteractiveStateLocked(state)
		if state.unsolicitedCancel != nil {
			state.unsolicitedCancel()
			state.unsolicitedCancel = nil
		}
		state.unsolicitedDone = nil
		if state.agentSession != nil {
			deadBackend = state.agentSession
			state.agentSession = nil
		}
		if pp := state.pending; pp != nil {
			state.pending = nil
			pp.resolve()
		}
		fresh := &interactiveState{placeholder: true, platform: p, replyCtx: replyCtx, eventsNeedResync: true}
		fresh.setLogicalSessionLocked(active)
		e.interactiveStates[key] = fresh
		return fresh, http.StatusAccepted, nil
	}
	if state.stopped || state.hasInFlightLifecycleOpLocked() || (req.NewSession && state.toolLimitStopped) {
		active.UnlockWithoutUpdate()
		return nil, http.StatusConflict, errors.New("primary session is changing")
	}
	switch {
	case state.agentSession != nil && state.agentSession.Alive():
		state.patrolReserved = true
		if state.logicalSessionID == "" || (state.logicalSession == nil && state.logicalSessionID == active.ID) {
			state.setLogicalSessionLocked(active)
		}
	case state.agentSession == nil && (state.placeholder || state.rotationRecovery):
		state.patrolReserved = false
		if state.logicalSessionID == "" || (state.logicalSession == nil && state.logicalSessionID == active.ID) {
			state.setLogicalSessionLocked(active)
		}
	default:
		deadBackend = state.agentSession
		replacement := state.replaceForPatrolLocked(p, replyCtx, req.SessionKey, expectedWorkspace)
		if replacement.logicalSessionID == "" || (replacement.logicalSession == nil && replacement.logicalSessionID == active.ID) {
			replacement.setLogicalSessionLocked(active)
		}
		e.interactiveStates[key] = replacement
	}
	return e.interactiveStates[key], http.StatusAccepted, nil
}

// A failed start, card-only state or dead backend has no consumer. Transfer
// its queue while both interactiveMu and the old state's mu are held. The
// old reader may need those locks to exit: signal it, never wait or Close.
func (state *interactiveState) replaceForPatrolLocked(p Platform, replyCtx any, route, workspace string) *interactiveState {
	state.markStoppedLocked()
	state.agentSession = nil
	if state.agentSessionIdleCancel != nil {
		state.agentSessionIdleCancel()
		state.agentSessionIdleCancel = nil
	}
	state.agentSessionIdleToken = 0
	if state.unsolicitedCancel != nil {
		state.unsolicitedCancel()
		state.unsolicitedCancel = nil
	}
	state.unsolicitedDone = nil
	if pp := state.pending; pp != nil {
		state.pending = nil
		pp.resolve()
	}
	if state.rotationRouteKey != "" {
		route = state.rotationRouteKey
	}
	if state.workspaceDir != "" {
		workspace = state.workspaceDir
	}
	replacement := &interactiveState{
		placeholder: true, platform: p, replyCtx: replyCtx, eventsNeedResync: true,
		logicalSessionID:               state.logicalSessionID,
		logicalSession:                 state.logicalSession,
		rotationRouteKey:               route,
		workspaceDir:                   workspace,
		agent:                          state.agent,
		goalSeq:                        state.goalSeq,
		pendingMessages:                state.pendingMessages,
		lastCompletedUserMessageTimeMs: state.lastCompletedUserMessageTimeMs,
		deleteMode:                     state.deleteMode,
		pendingProviderAdd:             state.pendingProviderAdd,
	}
	state.pendingMessages = nil
	state.deleteMode = nil
	state.pendingProviderAdd = nil
	return replacement
}

func (x *queueExecutor) run(engine *Engine, agent Agent, manager *SessionManager, active *Session, platform Platform, replyCtx any, key string, primary *interactiveState, entry *queueExecution) {
	req, observation := entry.request, entry.observation
	go x.reportTurn(entry)
	defer close(entry.runDone)
	defer observation.finish("failed", "error_or_interrupted", "")
	workspace := strings.TrimSuffix(key, ":"+req.SessionKey)
	if workspace == key {
		workspace = ""
	}

	session, turnKey := active, key
	sideCreated := false
	if req.NewSession {
		defer func() {
			if sideCreated {
				engine.cleanupInteractiveState(turnKey)
			}
			if engine.drainCanceled() {
				active.Unlock()
				return
			}
			// Transfer accept's primary reservation directly to the drain.
			// Releasing it here lets a new turn overtake queued timers.
			// A stop report waits for runDone, not for those timers to finish.
			go engine.drainOrphanedQueue(active, manager, key, agent, workspace)
		}()
	}
	observation.mu.Lock()
	entry.key = turnKey
	observation.mu.Unlock()
	if req.Mute {
		platform = &mutePlatform{platform}
	}
	if req.Visible && !req.Mute {
		// Feishu resolves literal @names as well as native mention markup.
		plain := strings.NewReplacer("@", "＠", "<", "＜").Replace(req.Prompt)
		if err := platform.Send(engine.ctx, replyCtx, plain); err != nil {
			if isBotNotInChatError(err) {
				slog.Warn("queue prompt copy failed: bot not in chat", "item_id", req.ItemID, "error", err)
				if req.NewSession {
					engine.releaseTakeoverForPatrol(key, primary, active)
				} else {
					engine.releaseOrDrainOrphanedQueue(active, manager, key, agent, workspace)
				}
				observation.finish(queueReportFailed, queueReasonBotNotInChat, err.Error())
				return
			}
			slog.Warn("queue prompt copy failed", "item_id", req.ItemID, "error", err)
		}
	}
	if req.NewSession {
		// Recycle an idle warm takeover synchronously (issue #327) before the
		// new_per_run side session starts. Returns false when the takeover
		// claim was already released and the primary reservation is drained by
		// the deferred handoff instead.
		if !engine.recycleTakeoverForPatrol(key, req.SessionKey, manager, active, platform, replyCtx, primary) {
			return
		}
		session = manager.NewSideSession(req.SessionKey, "queue-"+req.ItemID)
		session.TryLock()
		sideCreated = true
		turnKey = key + "#queue:" + session.ID
		observation.mu.Lock()
		entry.key = turnKey
		observation.mu.Unlock()
	}
	if tracker, ok := platform.(QueueReplyTracking); ok {
		replyCtx = tracker.WithQueueReplyTracking(replyCtx, observation.recordReplyID)
	}
	prompt := req.Prompt
	if req.DispatchPrompt != "" {
		prompt = req.DispatchPrompt
	}
	msg := &Message{
		SessionKey: req.SessionKey, Platform: platform.Name(), UserID: "center_queue",
		Content: prompt, ReplyCtx: replyCtx, queueItemID: req.ItemID, queueTurn: observation,
	}
	if !req.NewSession {
		msg.queuePlaceholder = primary
	}
	engine.processInteractiveMessageWith(platform, msg, session, agent, manager, turnKey, workspace, req.SessionKey)
}

// releaseTakeoverForPatrol drops an unused takeover claim outside all state
// locks and re-arms the idle close.
func (e *Engine) releaseTakeoverForPatrol(key string, primary *interactiveState, active *Session) {
	if primary == nil || active == nil {
		return
	}
	primary.mu.Lock()
	startIdle := e.releaseTakeoverClaimLocked(key, primary, active)
	primary.mu.Unlock()
	startIdle()
}

// recycleTakeoverForPatrol recycles an idle warm backend reserved for the
// new_per_run patrol, outside x.mu. The old state stays installed as a stop
// fence while the old backend closes synchronously (issue #327); only after
// the close completes is it replaced by a clean placeholder owned by active.
// Returns false when the claim was released instead and the caller must let
// the deferred drain release active.
func (e *Engine) recycleTakeoverForPatrol(key, route string, manager *SessionManager, active *Session, p Platform, replyCtx any, primary *interactiveState) bool {
	if primary == nil || active == nil {
		return true
	}
	e.interactiveMu.Lock()
	if e.interactiveStates[key] != primary {
		e.interactiveMu.Unlock()
		return true
	}
	primary.mu.Lock()
	if primary.stopped || primary.logicalSessionID == active.ID || primary.takeoverSession != active {
		primary.mu.Unlock()
		e.interactiveMu.Unlock()
		return true
	}
	if e.drainCanceled() || manager.LookupActive(route) != active || primary.hasCrossSessionActivityLocked() {
		startIdle := e.releaseTakeoverClaimLocked(key, primary, active)
		primary.mu.Unlock()
		e.interactiveMu.Unlock()
		startIdle()
		return false
	}
	primary.takeoverSession = nil
	backend := primary.agentSession
	primary.agentSession = nil
	e.fenceInteractiveStateLocked(primary)
	pending := primary.pending
	primary.pending = nil
	primary.mu.Unlock()
	e.interactiveMu.Unlock()
	if pending != nil {
		pending.resolve()
	}
	// Keep primary in interactiveStates[key] as a stop fence until the old
	// process is fully closed, then replace it with a clean placeholder.
	e.stopUnsolicitedReader(primary)
	if backend != nil {
		e.closeAgentSessionWithTimeout(key, backend)
	}
	e.interactiveMu.Lock()
	if e.interactiveStates[key] != primary {
		e.interactiveMu.Unlock()
		return false
	}
	if e.drainCanceled() || manager.LookupActive(route) != active {
		delete(e.interactiveStates, key)
		e.interactiveMu.Unlock()
		return false
	}
	fresh := &interactiveState{placeholder: true, platform: p, replyCtx: replyCtx, eventsNeedResync: true}
	fresh.setLogicalSessionLocked(active)
	e.interactiveStates[key] = fresh
	e.interactiveMu.Unlock()
	return true
}

func (x *queueExecutor) reportTurn(entry *queueExecution) {
	defer func() {
		x.mu.Lock()
		delete(x.items, entry.request.ItemID)
		x.mu.Unlock()
	}()

	itemID := entry.request.ItemID
	if !x.reportUntilAcknowledged(itemID, "started", entry.start) {
		return
	}
	select {
	case <-x.ctx.Done():
	case result := <-entry.observation.ended:
		result.TurnID, result.Attempt, result.StartedAt = entry.start.TurnID, entry.start.Attempt, entry.start.StartedAt
		entry.observation.mu.Lock()
		stopStarted := entry.observation.stopStarted
		entry.observation.mu.Unlock()
		if stopStarted && result.Status == queueReportFailed {
			ctx, cancel := context.WithTimeout(x.ctx, queueStopWait)
			defer cancel()
			select {
			case <-ctx.Done():
			case <-entry.stopDone:
				select {
				case <-ctx.Done():
				case <-entry.runDone:
				}
			}
		}
		x.reportUntilAcknowledged(itemID, "finished", result)
	}
}

func (x *queueExecutor) reportUntilAcknowledged(itemID, event string, body queueTurnReport) bool {
	delay := 250 * time.Millisecond
	for x.ctx.Err() == nil {
		err := x.report(x.ctx, itemID, event, body)
		if err == nil {
			return true
		}
		if gone := (queueReportGone{}); errors.As(err, &gone) {
			slog.Warn("queue report refused", "item_id", itemID, "event", event, "error", err)
			return false
		}
		if delay == 250*time.Millisecond {
			slog.Warn("queue report pending retry", "item_id", itemID, "event", event, "error", err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-x.ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		delay *= 2
		if delay > 15*time.Second {
			delay = 15 * time.Second
		}
	}
	return false
}

type queueStopRequest struct {
	ItemID      string    `json:"-"`
	Attempt     string    `json:"attempt"`
	TurnID      string    `json:"turn_id"`
	LastEventAt time.Time `json:"last_event_at"`
	Takeover    bool      `json:"takeover,omitempty"`
}

func (x *queueExecutor) stop(ctx context.Context, req queueStopRequest) (int, error) {
	x.mu.Lock()
	entry := x.items[req.ItemID]
	x.mu.Unlock()
	if entry == nil || req.Attempt == "" || entry.request.Attempt != req.Attempt ||
		req.TurnID == "" || entry.start.TurnID != req.TurnID {
		return http.StatusConflict, errQueueTurnChanged
	}
	o := entry.observation
	o.mu.Lock()
	if o.finished || (!req.Takeover && o.lastEventAt.After(req.LastEventAt)) {
		o.mu.Unlock()
		return http.StatusConflict, errQueueTurnChanged
	}
	if o.stopStarted {
		o.mu.Unlock()
		return http.StatusConflict, errQueueStopPending
	}
	key := entry.key
	o.mu.Unlock()
	if key == "" {
		return http.StatusConflict, errQueueTurnChanged
	}

	decision := make(chan error, 1)
	go func() {
		ready := false
		entry.engine.stopMatchedInteractiveSession(key, true, func(state *interactiveState) bool {
			o.mu.Lock()
			defer o.mu.Unlock()
			if ctx.Err() != nil || state.queueTurn != o || o.finished || (!req.Takeover && o.lastEventAt.After(req.LastEventAt)) {
				return false
			}
			ready = true
			if o.stopStarted {
				decision <- errQueueStopPending
				return false
			}
			o.stopStarted = true
			if req.Takeover {
				state.markStoppedLocked()
			}
			decision <- nil
			return true
		}, func() { close(entry.stopDone) }, req.Takeover)
		if !ready {
			decision <- errQueueTurnChanged
		}
	}()
	select {
	case err := <-decision:
		if err != nil {
			return http.StatusConflict, err
		}
		return http.StatusAccepted, nil
	case <-ctx.Done():
		return http.StatusGatewayTimeout, ctx.Err()
	}
}

func (p *queueRemote) stopTurn(ctx context.Context, req queueStopRequest) error {
	res, err := p.postJSON(ctx, "/x/turns/"+req.ItemID+"/stop", req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusAccepted:
		return nil
	case http.StatusConflict:
		var conflict struct{ Error string }
		if err := json.NewDecoder(res.Body).Decode(&conflict); err == nil && conflict.Error == errQueueStopPending.Error() {
			return errQueueStopPending
		}
		return errQueueTurnChanged
	default:
		return fmt.Errorf("executor returned HTTP %d", res.StatusCode)
	}
}

func (x *queueExecutor) serveTurns(w http.ResponseWriter, r *http.Request) {
	var request queueTurnRequest
	if !decodeQueueJSON(w, r, &request) {
		return
	}
	report, status, err := x.accept(request)
	if err != nil {
		queueHTTPError(w, status, err)
		return
	}
	apiJSON(w, status, report)
}

func decodeQueueJSON(w http.ResponseWriter, r *http.Request, body any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, queueBodyLimit)
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(body); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return false
	}
	return true
}

func (p *queueRemote) postJSON(ctx context.Context, path string, value any) (*http.Response, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return p.client.Do(req)
}

func (p *queueRemote) reportTurn(ctx context.Context, itemID, event string, report queueTurnReport) error {
	res, err := p.postJSON(ctx, "/v1/turns/"+itemID+"/"+event, report)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return nil
	case res.StatusCode >= 400 && res.StatusCode < 500 && res.StatusCode != http.StatusRequestTimeout &&
		res.StatusCode != http.StatusTooManyRequests:
		return queueReportGone{res.StatusCode}
	}
	return fmt.Errorf("center rejected report with HTTP %d", res.StatusCode)
}

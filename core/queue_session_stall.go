package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

type queueSessionStopRequest struct {
	Project       string    `json:"project"`
	SessionKey    string    `json:"session_key"`
	TurnStartedAt time.Time `json:"turn_started_at"`
	LastEventAt   time.Time `json:"last_event_at"`
	Preempt       bool      `json:"preempt,omitempty"`
}

type queueSessionStall struct {
	startedAt time.Time
	warned    bool
	stopping  bool
}

type queueSessionStop struct {
	instance string
	lane     string
	request  queueSessionStopRequest
}

const sessionStallReceiptPrefix = "session-stall:"

// Detect direct turns in the same poll that gates dispatch. Queue turns
// already have an item-scoped lifecycle and must stay on that path.
func (c *queueCenter) sessionStallsLocked(items []*queueItem, views map[string]queueView, now time.Time, preempting map[string]bool) []queueSessionStop {
	latest := make(map[string]*queueSource)
	waiting := make(map[string]bool)
	for _, it := range items {
		if it.Kind != queueKindOrder {
			continue
		}
		lane := it.lane()
		if queueTargetValid(it.Source) {
			latest[lane] = it.Source // items are ordered by sequence
		}
		if c.queueItemDispatchableLocked(it) {
			waiting[lane] = true
		}
	}

	var stops []queueSessionStop
	present := make(map[string]bool)
	for instance, view := range views {
		for _, row := range view.Sessions {
			if row.State != "busy" || row.ItemID != "" || row.TurnStartedAt == nil ||
				row.LastEventAt == nil || row.LastEventAt.Before(*row.TurnStartedAt) {
				continue
			}
			lane := instance + "\x00" + row.Project + "\x00" + row.SessionKey
			present[lane] = true
			if !view.Reachable || row.Halted || preempting[lane] || now.Sub(*row.LastEventAt) <= c.stallAfter {
				continue
			}
			stall := c.sessionStalls[lane]
			if !stall.startedAt.Equal(*row.TurnStartedAt) {
				stall = queueSessionStall{startedAt: *row.TurnStartedAt}
			}
			if !stall.warned {
				stall.warned = c.warnSessionStallLocked(instance, row, lane, latest[lane], views, now, waiting[lane])
			}
			if waiting[lane] && !stall.stopping && c.stopSession != nil && now.Sub(*row.LastEventAt) >= c.stopAfter {
				if halted, err := c.halt(row.SessionKey); err == nil && !halted {
					stall.stopping = true
					stops = append(stops, queueSessionStop{instance, lane, queueSessionStopRequest{
						Project: row.Project, SessionKey: row.SessionKey,
						TurnStartedAt: *row.TurnStartedAt, LastEventAt: *row.LastEventAt,
					}})
				}
			}
			c.sessionStalls[lane] = stall
		}
	}
	for lane := range c.sessionStalls {
		if !present[lane] {
			delete(c.sessionStalls, lane)
		}
	}
	return stops
}

func (c *queueCenter) warnSessionStallLocked(instance string, row queueSession, lane string, source *queueSource,
	views map[string]queueView, now time.Time, waiting bool) bool {
	key := fmt.Sprintf("%s%x", sessionStallReceiptPrefix, sha256.Sum256([]byte(lane+"\x00"+row.TurnStartedAt.UTC().Format(time.RFC3339Nano))))
	if _, exists := c.keys[key]; exists {
		return true
	}
	if !queueTargetValid(source) && c.stallNotifySession != "" {
		for _, candidate := range views[c.stallNotifyInstance].Sessions {
			if candidate.SessionKey != c.stallNotifySession {
				continue
			}
			if source != nil {
				slog.Warn("queue stall fallback session is ambiguous", "target_session", c.stallNotifySession)
				return false
			}
			source = &queueSource{Instance: c.stallNotifyInstance, Project: candidate.Project, SessionKey: candidate.SessionKey}
		}
	}
	if !queueTargetValid(source) && c.stallNotifySession != "" {
		return false // wait for the configured destination to become visible
	}
	reason := queueQuietReason(now, *row.LastEventAt)
	target := ""
	if queueTargetValid(source) {
		target = source.SessionKey
		wake := &queueItem{IdempotencyKey: key, Kind: queueKindCompletion, Priority: "P2",
			Prompt: fmt.Sprintf("【队列卡住预警】%s / %s / %s，%s。\n回合开始 %s。",
				instance, row.Project, row.SessionKey, reason, row.TurnStartedAt.Format(time.RFC3339Nano))}
		wake.assign(source)
		c.prepareLocked(wake)
		if err := c.commitWakesLocked("session stall warning", nil, []queuePendingWake{{receipt: wake}}); err != nil {
			slog.Error("queue session stall warning not persisted", "session_key", row.SessionKey, "error", err)
			return false
		}
	}
	slog.Warn("queue session stalled", "instance", instance, "project", row.Project, "session_key", row.SessionKey,
		"turn_started_at", row.TurnStartedAt, "target_session", target, "waiting", waiting, "reason", reason)
	return true
}

func (c *queueCenter) requestSessionStop(ctx context.Context, stop queueSessionStop) {
	stopCtx, cancel := context.WithTimeout(ctx, queueHTTPTimeout)
	defer cancel()
	err := c.stopSession(stopCtx, stop.instance, stop.request)
	c.mu.Lock()
	stall, found := c.sessionStalls[stop.lane]
	if found && stall.startedAt.Equal(stop.request.TurnStartedAt) && err != nil {
		stall.stopping = false // a later poll may retry a declined or unconfirmed request
		c.sessionStalls[stop.lane] = stall
	}
	c.mu.Unlock()
	if err == nil {
		c.signal()
	} else if !errors.Is(err, errQueueTurnChanged) && ctx.Err() == nil {
		slog.Warn("queue session automatic stop failed", "session_key", stop.request.SessionKey, "error", err)
	}
}

func (x *queueExecutor) serveSessionStop(w http.ResponseWriter, r *http.Request) {
	var req queueSessionStopRequest
	if !decodeQueueJSON(w, r, &req) {
		return
	}
	status, err := x.stopSession(r.Context(), req)
	if err != nil {
		queueHTTPError(w, status, err)
		return
	}
	apiJSON(w, status, map[string]bool{"ok": true})
}

func (x *queueExecutor) stopSession(ctx context.Context, req queueSessionStopRequest) (int, error) {
	if req.Project == "" || req.SessionKey == "" || req.TurnStartedAt.IsZero() {
		if req.Preempt {
			return http.StatusBadRequest, errors.New("project, session_key and turn_started_at are required")
		}
		return http.StatusBadRequest, errors.New("project, session_key, turn_started_at and last_event_at are required")
	}
	if !req.Preempt && req.LastEventAt.Before(req.TurnStartedAt) {
		return http.StatusBadRequest, errors.New("project, session_key, turn_started_at and last_event_at are required")
	}
	halted, err := x.halt(req.SessionKey)
	if err != nil {
		return http.StatusServiceUnavailable, err
	}
	if halted {
		return http.StatusLocked, errors.New("group is stopped")
	}
	x.api.mu.RLock()
	engine := x.api.engines[req.Project]
	x.api.mu.RUnlock()
	if engine == nil {
		return http.StatusNotFound, errors.New("project not found")
	}
	_, manager := engine.sessionContextForKey(req.SessionKey)
	session := manager.LookupActive(req.SessionKey)
	if session == nil {
		return http.StatusConflict, errQueueTurnChanged
	}
	key := engine.interactiveKeyForSessionKey(req.SessionKey)
	// Close the matched state through the existing stop lifecycle. Graceful
	// cancellation can re-read the agent's current turn after the match.
	var turnDone, backendClosed chan struct{}
	stopped := engine.stopMatchedInteractiveSession(key, !req.Preempt, func(state *interactiveState) bool {
		session.mu.Lock()
		defer session.mu.Unlock()
		if ctx.Err() != nil || state.stopped || state.queueTurn != nil || !session.busy || session.queueItemID != "" ||
			!session.queueTurnStart.Equal(req.TurnStartedAt) {
			return false
		}
		if req.Preempt {
			if state.pushRecovery || state.pushDrain || state.pushSealed || state.psSending != 0 {
				return false
			}
			if !isPreemptibleDirectTurnSource(session.queueTurnSource) || state.logicalSessionID != session.ID || session.directPreemptDone != nil {
				return false
			}
			for _, pending := range state.pendingMessages {
				if !isPreemptibleDirectTurnSource(pending.userID) {
					return false // preserve human input already queued in engine pendingMessages
				}
			}
			if q, ok := state.agentSession.(DeferredMessageSender); ok && q.PendingMidTurnMessages() > 0 {
				return false // preserve human input queued in backend deferred FIFO
			}
			turnDone = make(chan struct{})
			backendClosed = make(chan struct{})
			session.directPreemptDone = turnDone
			state.directPreempted = true
		} else if session.queueLastEventAt.After(req.LastEventAt) {
			return false
		}
		state.markStoppedLocked()
		return true
	}, func() {
		if backendClosed != nil {
			close(backendClosed)
		}
	}, true, "")
	if !stopped {
		return http.StatusConflict, errQueueTurnChanged
	}
	if req.Preempt {
		for _, done := range []<-chan struct{}{turnDone, backendClosed} {
			select {
			case <-done:
			case <-ctx.Done():
				slog.Warn("queue session stop timed out waiting for teardown", "project", req.Project,
					"session_key", req.SessionKey, "turn_started_at", req.TurnStartedAt, "error", ctx.Err())
				return http.StatusGatewayTimeout, fmt.Errorf("wait for preempted session stop: %w", ctx.Err())
			}
		}
	}
	slog.Info("queue session stop accepted", "project", req.Project, "session_key", req.SessionKey,
		"turn_started_at", req.TurnStartedAt, "preempt", req.Preempt)
	return http.StatusAccepted, nil
}

func (p *queueRemote) stopSession(ctx context.Context, req queueSessionStopRequest) error {
	res, err := p.postJSON(ctx, "/x/sessions/stop", req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusAccepted:
		return nil
	case http.StatusConflict:
		return errQueueTurnChanged
	default:
		return fmt.Errorf("executor returned HTTP %d", res.StatusCode)
	}
}

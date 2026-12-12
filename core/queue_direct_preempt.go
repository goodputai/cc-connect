package core

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
)

const queueDirectPreemptMaxAttempts = 3

type queueDirectPreempt struct {
	startedAt time.Time
	retryAt   time.Time
	attempts  int
	inFlight  bool
	accepted  bool
}

func (c *queueCenter) pruneDirectPreemptsLocked(views map[string]queueView) {
	for lane, stop := range c.directPreempts {
		if stop.inFlight {
			continue
		}
		instance, rest, _ := strings.Cut(lane, "\x00")
		project, key, _ := strings.Cut(rest, "\x00")
		view := views[instance]
		if !view.Reachable {
			continue
		}
		row, found := view.session(project, key)
		if !found || row.TurnStartedAt == nil || !row.TurnStartedAt.Equal(stop.startedAt) {
			delete(c.directPreempts, lane)
		}
	}
}

func (it *queueItem) clearDirectPreempt() {
	it.Preempt = false
	it.PreemptTurnStartedAt, it.PreemptAttemptedAt, it.PreemptAttempts = nil, nil, 0
}

// Bind every eligible request to the observed turn and charge the attempt
// in the WAL before sending it. All requests for this turn share a budget.
func (c *queueCenter) claimDirectPreemptLocked(instance, lane string, row queueSession, now time.Time, busyCronPrefix map[string]bool) (queueSessionStop, bool) {
	if c.disableTakeover || c.stopSession == nil || row.Halted || row.State != "busy" || row.ItemID != "" ||
		!isPreemptibleDirectTurnSource(row.TurnSource) || row.TurnStartedAt == nil || row.TurnStartedAt.IsZero() {
		return queueSessionStop{}, false
	}
	started := *row.TurnStartedAt
	stop := c.directPreempts[lane]
	if !stop.inFlight && !stop.startedAt.Equal(started) {
		stop = queueDirectPreempt{startedAt: started}
	}
	tick := c.tick
	if tick <= 0 {
		tick = queuePollInterval
	}
	var matching []*queueItem
	for _, it := range c.laneOrderLocked(lane) {
		if !it.Preempt || !c.queueItemDispatchableLocked(it) ||
			(it.PreemptTurnStartedAt != nil && !it.PreemptTurnStartedAt.Equal(started)) {
			continue
		}
		if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" && busyCronPrefix[prefix] {
			continue
		}
		if it.hasFallback() {
			if halted, err := c.isItemGroupHalted(it); err != nil || halted {
				continue
			}
		}
		matching = append(matching, it)
		if it.PreemptAttempts > stop.attempts {
			stop.attempts = it.PreemptAttempts
			if it.PreemptAttemptedAt != nil {
				stop.retryAt = it.PreemptAttemptedAt.Add(tick)
			}
		}
	}
	if len(matching) == 0 {
		return queueSessionStop{}, false
	}
	send := !stop.inFlight && !stop.accepted && stop.attempts < queueDirectPreemptMaxAttempts && !now.Before(stop.retryAt)
	active := send || stop.inFlight || (stop.accepted && now.Before(stop.retryAt)) ||
		(!stop.accepted && stop.attempts < queueDirectPreemptMaxAttempts)
	var changes []*queueItem
	for _, it := range matching {
		if !send && it.PreemptTurnStartedAt != nil {
			continue
		}
		next := it.clone()
		if next.PreemptTurnStartedAt == nil {
			next.PreemptTurnStartedAt = row.TurnStartedAt
			next.note(now, next.Status, "direct turn preempt targeted "+started.Format(time.RFC3339Nano))
		}
		if send {
			next.PreemptAttempts, next.PreemptAttemptedAt = stop.attempts+1, &now
		}
		changes = append(changes, next)
	}
	if len(changes) != 0 {
		if err := c.commitLocked("direct turn preempt", changes...); err != nil {
			slog.Error("queue direct preempt not persisted", "session_key", row.SessionKey, "error", err)
			return queueSessionStop{}, active
		}
	}
	if active && busyCronPrefix != nil {
		for _, it := range matching {
			if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" {
				busyCronPrefix[prefix] = true
			}
		}
	}
	if !send {
		return queueSessionStop{}, active
	}
	stop.inFlight = true
	stop.attempts++
	c.directPreempts[lane] = stop
	// Keep LastEventAt zero. A legacy executor ignores Preempt and rejects
	// the missing activity timestamp before it can stop anything.
	return queueSessionStop{instance, lane, queueSessionStopRequest{
		Project: row.Project, SessionKey: row.SessionKey, TurnStartedAt: *row.TurnStartedAt, Preempt: true,
	}}, true
}

func (c *queueCenter) requestDirectPreempt(ctx context.Context, stop queueSessionStop) {
	stopCtx, cancel := context.WithTimeout(ctx, queueHTTPTimeout)
	defer cancel()
	err := c.stopSession(stopCtx, stop.instance, stop.request)
	c.mu.Lock()
	tick := c.tick
	if tick <= 0 {
		tick = queuePollInterval
	}
	state := c.directPreempts[stop.lane]
	state.inFlight = false
	state.accepted = err == nil
	state.retryAt = c.now().Add(tick)
	c.directPreempts[stop.lane] = state
	c.mu.Unlock()

	// Re-read the local view immediately. A remote stop also wakes the
	// fleet poller, which signals again after publishing its fresh view.
	c.signal()
	if err == nil || ctx.Err() != nil {
		return
	}
	if !errors.Is(err, errQueueTurnChanged) || state.attempts == queueDirectPreemptMaxAttempts {
		slog.Warn("queue direct preempt not accepted", "session_key", stop.request.SessionKey,
			"turn_started_at", stop.request.TurnStartedAt, "attempt", state.attempts, "error", err)
	}
}

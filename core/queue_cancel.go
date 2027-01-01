package core

import (
	"log/slog"
	"time"
)

// markCancelled changes the durable state without treating the order as failed
// or delivered. The caller commits this together with dependency effects.
func (c *queueCenter) markCancelled(it *queueItem, reason string) string {
	now := c.now()
	it.Status, it.FinishedAt, it.Reason = queueStatusCancelled, &now, reason
	it.Result, it.LastError, it.Tail = "", "", ""
	it.CheckRestart, it.RestartPending, it.RetryHeld = false, false, false
	it.clearCompletionPreempt()
	it.clearStall()
	it.CoalescedCompletions = nil
	note := "cancelled: " + reason
	it.note(now, it.Status, note)
	return note
}

// prepareCancelledStop retains the exact attempt for the forced stop RPC.
// A preempted completion can still have its original turn running.
func (c *queueCenter) prepareCancelledStop(it, previous *queueItem) {
	if it.OrphanStop != nil {
		// The durable conditional stop owns this lane. Never upgrade to takeover.
		return
	}
	if previous.PreemptStopAttempt != "" {
		it.Attempt, it.TurnID = previous.PreemptStopAttempt, previous.PreemptStopTurnID
	} else if !previous.hasDispatchedTurn() || previous.Attempt == "" {
		it.DispatchedAt, it.ExecutionStartedAt = nil, nil
		// Detached timeout records still identify the old turn even when
		// cancellation races an offline or temporarily incomplete fleet view.
		if previous.Status != queueStatusQueued || previous.Executor != nil || previous.Attempt == "" || previous.TurnID == "" {
			it.TurnID, it.Attempt = "", ""
		}
		return
	}
	it.CancelStopPending = true
	it.TakeoverStopAccepted, it.TakeoverStopFailures = false, 0
	if it.TurnID == "" {
		it.StopRecheckAfter = c.nextCancelledStopRecheck(c.now())
	}
}

func (c *queueCenter) nextCancelledStopRecheck(now time.Time) *time.Time {
	interval := c.tick
	if interval <= 0 {
		interval = queuePollInterval
	}
	recheck := now.Add(interval)
	return &recheck
}

func cancelledStopRecheckReady(it *queueItem, view queueView, now time.Time) bool {
	return view.Reachable && it.StopRecheckAfter != nil && !now.Before(*it.StopRecheckAfter) &&
		view.FetchedAt != nil && view.FetchedAt.After(*it.StopRecheckAfter)
}

// deferCancelledStopRecheckLocked anchors the observation after the start
// RPC settles, or establishes a deadline for older WAL entries.
func (c *queueCenter) deferCancelledStopRecheckLocked(it *queueItem, now time.Time) {
	next := it.clone()
	next.StopRecheckAfter = c.nextCancelledStopRecheck(now)
	if err := c.commitLocked("cancelled turn awaiting executor view", next); err != nil {
		slog.Warn("queue cancellation recheck not persisted", "item_id", it.ID, "error", err)
	}
}

func (c *queueCenter) reconcileCancelledStopViewLocked(it *queueItem, view queueView, now time.Time) *queueItem {
	if !it.CancelStopPending || !takeoverStopNeeded(it) || c.inflight[it.ID] || c.takeoverStops[it.ID] {
		return it
	}
	if !view.Reachable {
		var reason string
		if view.UnreachableSince != nil && now.Sub(*view.UnreachableSince) >= queueExecutorGrace {
			reason = "cancelled turn executor unreachable past grace"
		} else if !view.Known {
			ref := it.FinishedAt
			if ref == nil {
				ref = it.StartedAt
			}
			if ref == nil {
				ref = it.DispatchedAt
			}
			if ref != nil && now.Sub(*ref) >= queueExecutorGrace {
				reason = "cancelled turn executor unknown past grace"
			}
		}
		if reason == "" {
			return it
		}
		next := it.clone()
		next.CancelStopPending, next.StopRecheckAfter = false, nil
		next.note(now, next.Status, reason)
		if err := c.commitLocked(reason, next); err != nil {
			slog.Warn("queue cancelled turn unreachable convergence not persisted", "item_id", it.ID, "error", err)
			return it
		}
		return next
	}
	if it.TurnID != "" && it.TakeoverStopFailures == 0 {
		return it
	}
	if it.StopRecheckAfter == nil {
		c.deferCancelledStopRecheckLocked(it, now)
		return it
	}
	if !cancelledStopRecheckReady(it, view, now) {
		return it
	}
	// Executor snapshots retain the item while it is starting, running,
	// or waiting for a report acknowledgement. A matching row with an
	// incomplete turn ID is also insufficient evidence of absence.
	if row, ok := view.session(it.Project, it.SessionKey); ok && row.ItemID == it.ID {
		return it
	}
	next := it.clone()
	next.CancelStopPending, next.StopRecheckAfter = false, nil
	const note = "cancelled turn absent from executor"
	next.note(now, next.Status, note)
	if err := c.commitLocked(note, next); err != nil {
		slog.Warn("queue cancelled turn absence not persisted", "item_id", it.ID, "error", err)
		return it
	}
	return next
}

// reconcileCancelledTurnLocked accepts late reports without running their
// ordinary completion or retry logic. Only stop delivery bookkeeping changes.
func (c *queueCenter) reconcileCancelledTurnLocked(it *queueItem, event string, body queueTurnReport) error {
	if !it.CancelStopPending || body.Attempt == "" || body.Attempt != it.Attempt ||
		body.TurnID == "" || (it.TurnID != "" && body.TurnID != it.TurnID) {
		return nil
	}
	next := it.clone()
	note := "cancelled turn ended"
	if event == "started" {
		if next.TurnID != "" {
			return nil
		}
		next.TurnID = body.TurnID
		if next.TakeoverStopFailures == 0 {
			next.StopRecheckAfter = nil
		}
		note = "cancelled turn identified"
	} else {
		next.CancelStopPending, next.StopRecheckAfter = false, nil
	}
	next.note(c.now(), next.Status, note)
	if err := c.commitLocked(note, next); err != nil {
		return err
	}
	c.signal()
	return nil
}

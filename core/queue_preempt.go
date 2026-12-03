package core

import "log/slog"

func (c *queueCenter) requeuePreemptedCompletion(item *queueItem, by, reason string) {
	item.PreemptedBy = by
	item.PreemptStopAttempt, item.PreemptStopTurnID = item.Attempt, item.TurnID
	item.TakeoverStopFailures, item.TakeoverStopAccepted = 0, false
	item.Status = queueStatusQueued
	item.CoalescedCompletions, item.DispatchBody = nil, ""
	item.DispatchedAt, item.StartedAt, item.ExecutionStartedAt, item.FinishedAt = nil, nil, nil, nil
	item.Attempt, item.TurnID = "", ""
	item.RestartPending, item.CheckRestart = false, false
	item.Result, item.LastError, item.Reason = "", "", ""
	item.clearStall()
	item.note(c.now(), item.Status, "preempted by "+by+": "+reason)
}

func (it *queueItem) clearCompletionPreempt() {
	if it.PreemptedBy == "" {
		return
	}
	if it.LastError == takeoverStopLimitError {
		it.LastError = ""
	}
	it.PreemptedBy, it.PreemptStopAttempt, it.PreemptStopTurnID = "", "", ""
	it.TakeoverStopAccepted, it.TakeoverStopFailures = false, 0
}

func (c *queueCenter) preemptReplacementLocked(it *queueItem) string {
	if it.Status != queueStatusQueued || it.Executor == nil || it.PreemptedBy == "" {
		return ""
	}
	target := c.items[it.PreemptedBy]
	if target == nil || target.Kind != queueKindOrder || target.lane() != it.lane() || !c.queueItemDispatchableLocked(target) {
		return ""
	}
	return target.ID
}

func matchesTakeoverStop(it *queueItem, req queueStopRequest) bool {
	if !takeoverStopNeeded(it) {
		return false
	}
	if it.CancelStopPending {
		return it.Attempt == req.Attempt && (it.TurnID == "" || it.TurnID == req.TurnID)
	}
	if it.Kind == queueKindCompletion {
		return it.PreemptStopAttempt == req.Attempt && it.PreemptStopTurnID == req.TurnID
	}
	return it.Attempt == req.Attempt
}

// A takeover can beat the start acknowledgement. Bind the old turn ID from
// that acknowledgement or the executor's session view before sending stop.
func (c *queueCenter) recordPreemptStopTurnLocked(it *queueItem, turnID string) *queueItem {
	if it.PreemptStopTurnID != "" || turnID == "" {
		return it
	}
	next := it.clone()
	next.PreemptStopTurnID = turnID
	if err := c.commitLocked("takeover stop turn reconciled", next); err != nil {
		slog.Warn("queue takeover turn not persisted", "item_id", it.ID, "error", err)
		return it
	}
	return next
}

// A newly dispatched turn can already have offered this receipt. A stale
// stop must not revise the receipt after that turn captured its revision.
func (c *queueCenter) preemptLaneRunningLocked(it *queueItem) bool {
	for _, active := range c.items {
		if active.Status == queueStatusRunning && active.Executor != nil && active.lane() == it.lane() {
			return true
		}
	}
	return false
}

func (c *queueCenter) takeoverStopFromViewLocked(it *queueItem, view queueView) *queueItem {
	if !view.Reachable || (!takeoverStopNeeded(it) && it.PreemptStopAttempt == "") {
		return nil
	}
	if it.CancelStopPending {
		// A live local view can be refreshed as quickly as the scheduler
		// can loop. Wait for the deadline and for a view fetched after it.
		if it.StopRecheckAfter != nil && (c.now().Before(*it.StopRecheckAfter) ||
			view.FetchedAt == nil || !view.FetchedAt.After(*it.StopRecheckAfter)) {
			return nil
		}
		if it.TurnID != "" && it.TakeoverStopFailures == 0 {
			// The first request can use the start acknowledgement even
			// when the cached session view still predates dispatch.
			return it
		}
	}
	row, ok := view.session(it.Project, it.SessionKey)
	if !ok || row.ItemID != it.ID || row.TurnID == "" {
		return nil
	}
	if it.Kind == queueKindCompletion && !it.CancelStopPending {
		if it.PreemptStopTurnID == "" && c.preemptLaneRunningLocked(it) {
			return nil
		}
		it = c.recordPreemptStopTurnLocked(it, row.TurnID)
		if takeoverStopNeeded(it) && it.PreemptStopTurnID == row.TurnID {
			return it
		}
		return nil
	}
	active := it.clone()
	active.TurnID = row.TurnID
	return active
}

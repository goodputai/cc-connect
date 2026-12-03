package core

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
func (it *queueItem) prepareCancelledStop(previous *queueItem) {
	if previous.PreemptStopAttempt != "" {
		it.Attempt, it.TurnID = previous.PreemptStopAttempt, previous.PreemptStopTurnID
	} else if previous.Status != queueStatusRunning || previous.DispatchedAt == nil || previous.Attempt == "" {
		return
	}
	it.CancelStopPending = true
	it.TakeoverStopAccepted, it.TakeoverStopFailures = false, 0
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
		note = "cancelled turn identified"
	} else {
		next.CancelStopPending, next.StopRecheckAfter = false, nil
	}
	if err := c.commitLocked(note, next); err != nil {
		return err
	}
	c.signal()
	return nil
}

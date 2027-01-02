package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	queueDefaultStallAfter = 10 * time.Minute
	queueDefaultStopAfter  = 30 * time.Minute
	queueStopWait          = agentSessionCloseTimeout + 2*queueHTTPTimeout
	queueAutoStopLimit     = 2
	queueCodeStalled       = "stalled"
	queueCodeTurnRunning   = "turn_running"
	queueCodeSessionBusy   = "session_busy"
)

var (
	errQueueStalled     = errors.New("stalled: executor turn has no recent events")
	errQueueSessionBusy = errors.New("new_session cannot run concurrently while target session is busy; lane is single-in-flight")
	errQueueTurnChanged = errors.New("executor turn ended or activity resumed")
	errQueueStopPending = errors.New("executor turn already stopping")
)

func queueStallThresholds(stall, stop string) (time.Duration, time.Duration, error) {
	stallAfter, stopAfter := queueDefaultStallAfter, queueDefaultStopAfter
	var err error
	stallAfter, err = parseQueueStallAfter(stall)
	if err != nil {
		return 0, 0, fmt.Errorf("queue_center: %w", err)
	}
	if stop != "" {
		stopAfter, err = time.ParseDuration(stop)
		if err != nil || stopAfter <= 0 {
			return 0, 0, errors.New("queue_center.stop_after must be a positive duration")
		}
	}
	if stopAfter <= stallAfter {
		return 0, 0, errors.New("queue_center.stop_after must exceed stall_after")
	}
	return stallAfter, stopAfter, nil
}

func parseQueueStallAfter(value string) (time.Duration, error) {
	if value == "" {
		return queueDefaultStallAfter, nil
	}
	threshold, err := time.ParseDuration(value)
	if err != nil || threshold <= 0 {
		return 0, errors.New("stall_after must be a positive duration")
	}
	return threshold, nil
}

func (it *queueItem) clearStall() {
	it.Stalled, it.StopFailed = false, false
	it.LastEventAt, it.StopRequestedAt, it.StopRecheckAfter = nil, nil, nil
}

func (c *queueCenter) targetStalledLocked(src *queueSource, views map[string]queueView) bool {
	view := views[src.Instance]
	row, ok := view.session(src.Project, src.SessionKey)
	if !view.Reachable || !ok || row.State != "busy" {
		return false
	}
	if row.ItemID != "" {
		// Finished receipts can reach the center before its next fleet poll.
		it := c.items[row.ItemID]
		if it == nil || it.Status != queueStatusRunning || it.TurnID == "" || it.TurnID != row.TurnID ||
			it.StartedAt == nil || view.FetchedAt == nil || !view.FetchedAt.After(*it.StartedAt) {
			return false
		}
	}
	return row.LastEventAt != nil && c.now().Sub(*row.LastEventAt) > c.stallAfter
}

func queueQuietReason(now, lastEvent time.Time) string {
	quiet := now.Sub(lastEvent)
	if quiet < time.Minute {
		return fmt.Sprintf("执行方 %d 秒无事件", int(quiet.Round(time.Second)/time.Second))
	}
	return fmt.Sprintf("执行方 %d 分钟无事件", int(quiet/time.Minute))
}

func (c *queueCenter) updateStallLocked(it *queueItem, views map[string]queueView, now time.Time) bool {
	if it.StopRequestedAt != nil {
		if !it.StopFailed {
			if now.Sub(*it.StopRequestedAt) >= queueStopWait {
				c.failAutoStopLocked(it, views, "超时未收到回合结束确认")
			}
			return false
		}
	}
	view := views[it.Instance]
	row, ok := view.session(it.Project, it.SessionKey)
	if !view.Reachable || !ok || row.ItemID != it.ID || row.LastEventAt == nil || it.StartedAt == nil ||
		row.TurnID == "" || row.TurnID != it.TurnID || view.FetchedAt == nil || !view.FetchedAt.After(*it.StartedAt) {
		return false
	}
	lastEvent := *row.LastEventAt
	if it.StopRecheckAfter != nil && !lastEvent.After(*it.LastEventAt) &&
		now.Sub(*it.StopRecheckAfter) >= queueStopWait && !it.StopFailed {
		c.failAutoStopLocked(it, views, "执行方未确认回合停止")
		return false
	}
	quiet := now.Sub(lastEvent)
	next := it.clone()
	if quiet <= c.stallAfter {
		if it.Stalled {
			// Resumed activity ends the stall episode, including a failed stop:
			// a later stall warns and stops again, and a later failure is ordinary.
			next.clearStall()
			next.LastError = ""
			c.saveStallLocked(next, "executor activity resumed", queuePendingWake{})
		}
		return false
	}
	// After the initial deadline a live heartbeat has already passed the
	// center's silence check. Do not issue a competing stall wake or stop.
	if now.Sub(*it.StartedAt) >= c.turnTimeout {
		return false
	}
	// The current timestamp stays with its stall episode. A later event starts
	// a new episode, even when the center was offline during the recovery.
	if !it.Stalled || it.LastEventAt == nil || lastEvent.After(*it.LastEventAt) {
		if next.StopFailed {
			return false
		}
		next.Stalled, next.LastEventAt = true, &lastEvent
		next.LastError = queueQuietReason(now, lastEvent)
		wake := c.prepareWakeLocked(next, queueDependencyOwner(next, views), ":stalled:"+it.Attempt+":"+lastEvent.Format(time.RFC3339Nano), nil)
		if !c.saveStallLocked(next, next.LastError, wake) {
			return false
		}
		next = c.items[it.ID].clone()
	}
	if quiet > c.stopAfter && c.stopTurn != nil && it.TurnID != "" && !it.StopFailed &&
		(it.StopRecheckAfter == nil || lastEvent.After(*it.LastEventAt)) {
		next.StopRequestedAt = &now
		// This step sends the stop itself. Do not kick another step on
		// each request: contention must retry at the normal cadence.
		const note = "requested automatic stop"
		next.note(now, next.Status, note)
		if err := c.commitLocked(note, next); err != nil {
			slog.Error("queue stop request not persisted", "item_id", next.ID, "error", err)
			return false
		}
		return true
	}
	return false
}

func (c *queueCenter) saveStallLocked(next *queueItem, note string, wake queuePendingWake) bool {
	next.note(c.now(), next.Status, note)
	err := c.commitWakesLocked(note, []*queueItem{next}, []queuePendingWake{wake})
	if err != nil {
		slog.Error("queue stall state not persisted", "item_id", next.ID, "error", err)
	}
	return err == nil
}

func (c *queueCenter) requestAutoStop(ctx context.Context, item *queueItem) {
	stopCtx, cancel := context.WithTimeout(ctx, queueHTTPTimeout)
	defer cancel()
	err := c.stopTurn(stopCtx, item.Instance, queueStopRequest{
		ItemID: item.ID, Attempt: item.Attempt, TurnID: item.TurnID, LastEventAt: *item.LastEventAt,
	})
	if err == nil || errors.Is(err, errQueueStopPending) || ctx.Err() != nil {
		return
	}
	views := c.views()
	c.mu.Lock()
	defer c.mu.Unlock()
	it := c.items[item.ID]
	if it == nil || it.Status != queueStatusRunning || it.Attempt != item.Attempt || it.StopRequestedAt == nil || it.StopFailed {
		return
	}
	if errors.Is(err, errQueueTurnChanged) || errors.Is(err, errQueueSessionBusy) {
		next := it.clone()
		next.StopRequestedAt = nil
		note := "executor declined stale stop request"
		next.StopRecheckAfter = it.StopRequestedAt
		if errors.Is(err, errQueueSessionBusy) {
			next.StopRecheckAfter = nil
			note = "executor busy during stop check"
		}
		if err := c.commitLocked(note, next); err != nil {
			slog.Error("queue stop rejection not persisted", "item_id", next.ID, "error", err)
		}
		return
	}
	c.failAutoStopLocked(it, views, err.Error())
}

func (c *queueCenter) failAutoStopLocked(it *queueItem, views map[string]queueView, cause string) {
	next := it.clone()
	next.StopFailed = true
	next.LastError = "自动停止失败：" + cause
	wake := c.prepareWakeLocked(next, queueDependencyOwner(next, views), ":stop-failed:"+it.Attempt, nil)
	c.saveStallLocked(next, next.LastError, wake)
}

func (c *queueCenter) completeAutoStopLocked(it *queueItem, views map[string]queueView) error {
	next := it.clone()
	quiet := "执行方回合已结束"
	if it.LastEventAt != nil {
		quiet = queueQuietReason(*it.StopRequestedAt, *it.LastEventAt)
	}
	next.Status, next.DispatchedAt, next.StartedAt = queueStatusQueued, nil, nil
	next.CoalescedCompletions = nil
	next.Attempts++
	next.RetryHeld = next.Attempts >= queueAutoStopLimit
	next.LastError = quiet + "，已自动停止并重派"
	if next.RetryHeld {
		next.LastError = quiet + "，已自动停止，等待负责人处理"
	}
	next.clearStall()
	next.note(c.now(), next.Status, next.LastError)
	wake := c.prepareWakeLocked(next, queueDependencyOwner(next, views), ":auto-stopped:"+it.Attempt, nil)
	return c.commitWakesLocked(next.LastError, []*queueItem{next}, []queuePendingWake{wake})
}

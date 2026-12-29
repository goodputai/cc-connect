package core

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// The attempt, turn and lane stay on the item. Never advance the event
// watermark on retries, including retries after WAL replay.
type queueOrphanStop struct {
	LastEventAt time.Time `json:"last_event_at"`
	RequestedAt time.Time `json:"requested_at"`
}

func freshOrphanView(v queueView, now time.Time) bool {
	return v.Reachable && v.FetchedAt != nil && !v.FetchedAt.After(now) && now.Sub(*v.FetchedAt) <= queueHTTPTimeout
}

// The clock can cross the deadline before step journals its decision.
// Neither injection path nor takeover may race that transition.
func (c *queueCenter) orphanProtected(it *queueItem) bool {
	return it.OrphanStop != nil || (it.hasDispatchedTurn() && it.StartedAt != nil && c.now().Sub(*it.StartedAt) >= c.turnTimeout)
}

// Dependency changes can overwrite LastError. Only persisted identity
// determines whether an unassigned item may still own an executor turn.
func detachedTurn(it *queueItem) bool {
	return it.Status == queueStatusQueued && it.Executor == nil && it.Attempt != "" && it.TurnID != ""
}

// A logical replacement is safe again once the original turn is gone.
func (c *queueCenter) detachedBusyLocked(it *queueItem, view queueView, now time.Time) bool {
	if !detachedTurn(it) {
		return false
	}
	if c.inflight[it.ID] || c.takeoverStops[it.ID] {
		return true
	}
	if !freshOrphanView(view, now) {
		// Older journals retained both IDs even for an acknowledged failure.
		// Read the actual running -> queued transition, not a later diagnostic
		// (e.g. dependency cancellation). Missing evidence stays reserved.
		for i := len(it.History) - 1; i > 0; i-- {
			ev := it.History[i]
			if ev.Status == queueStatusQueued && it.History[i-1].Status == queueStatusRunning {
				// Bare lost-finish comes from a newer observation of absence.
				return ev.Note == "timed_out" || strings.HasPrefix(ev.Note, "timed_out:") ||
					ev.Note == "lost-finish: executor unreachable" || ev.Note == "lost-finish: executor unknown"
			}
		}
		return true
	}
	row, _ := view.session(it.Project, it.SessionKey)
	return row.ItemID == it.ID && row.TurnID == it.TurnID
}

func (c *queueCenter) orphanCandidate(it *queueItem, v queueView, now time.Time) (queueSession, bool) {
	if it == nil || !freshOrphanView(v, now) || it.CancelStopPending || it.SupersededBy != "" || it.PreemptStopAttempt != "" {
		return queueSession{}, false
	}
	switch it.Status {
	case queueStatusRunning:
		if !it.hasDispatchedTurn() || it.StartedAt == nil || now.Sub(*it.StartedAt) < c.turnTimeout || !v.FetchedAt.After(*it.StartedAt) {
			return queueSession{}, false
		}
	case queueStatusQueued:
		if !detachedTurn(it) {
			return queueSession{}, false
		}
	case queueStatusCancelled:
	default:
		return queueSession{}, false
	}
	row, ok := v.session(it.Project, it.SessionKey)
	if !ok || row.State != "busy" || row.Halted || row.Finished || row.ItemID != it.ID || row.Attempt == "" || row.TurnID == "" ||
		row.LastEventAt == nil || row.LastEventAt.IsZero() || row.LastEventAt.After(now) ||
		row.Attempt != it.Attempt || row.TurnID != it.TurnID || (it.OrphanStop != nil && row.LastEventAt.Before(it.OrphanStop.LastEventAt)) {
		return queueSession{}, false
	}
	halted, err := c.isItemGroupHalted(it)
	return row, err == nil && !halted
}

func (it *queueItem) withOrphanStop(row queueSession, now time.Time) *queueItem {
	next := it.clone()
	// Retire a failed stall stop. A later failed receipt belongs to this
	// decision and must not trigger the old auto-retry path.
	next.clearStall()
	next.OrphanStop = &queueOrphanStop{*row.LastEventAt, now}
	const note = "conditional orphan stop requested"
	next.note(now, next.Status, note)
	return next
}

func (c *queueCenter) persistOrphanLocked(it *queueItem, row queueSession, now time.Time) error {
	return c.commitLocked("conditional orphan stop requested", it.withOrphanStop(row, now))
}

// A legacy cancellation may have discarded both IDs. Only an explicit
// caller presenting both values can recover them from the same fleet row.
func (c *queueCenter) orphanStop(id string, req queueStopRequest) (*queueItem, int, error) {
	views := c.views()
	c.mu.Lock()
	defer c.mu.Unlock()
	it := c.items[id]
	if it == nil {
		return nil, http.StatusNotFound, errors.New("item not found")
	}
	if it.Status == queueStatusCancelled && it.Attempt == "" && it.TurnID == "" {
		it = it.clone()
		it.Attempt, it.TurnID = req.Attempt, req.TurnID
	}
	now := c.now()
	row, ok := c.orphanCandidate(it, views[it.Instance], now)
	if !ok || row.StopStarted || req.Takeover || req.Attempt != it.Attempt || req.TurnID != it.TurnID || !req.LastEventAt.Equal(*row.LastEventAt) || c.inflight[id] || c.takeoverStops[id] {
		return nil, http.StatusConflict, errQueueTurnChanged
	}
	if it.OrphanStop == nil || row.LastEventAt.After(it.OrphanStop.LastEventAt) {
		if it.OrphanStop != nil && !views[it.Instance].FetchedAt.After(it.OrphanStop.RequestedAt) {
			return nil, http.StatusConflict, errQueueTurnChanged
		}
		if err := c.persistOrphanLocked(it, row, now); err != nil {
			return nil, http.StatusServiceUnavailable, err
		}
	}
	c.signal()
	return c.items[id].clone(), http.StatusAccepted, nil
}

// A 202 only acknowledges the request. Keep the lane reserved until a
// matching terminal report or a newer observation proves the turn gone.
func (c *queueCenter) reconcileOrphanLocked(it *queueItem, v queueView, views map[string]queueView, now time.Time) bool {
	if c.takeoverStops[it.ID] || c.inflight[it.ID] || !freshOrphanView(v, now) {
		return false
	}
	row, found := v.session(it.Project, it.SessionKey)
	if !found || row.ItemID != it.ID || (row.TurnID != "" && row.TurnID != it.TurnID) {
		if !v.FetchedAt.After(it.OrphanStop.RequestedAt) {
			return false
		}
		next := it.clone()
		next.OrphanStop = nil
		// This observation proves exit. Do not re-reserve the item when
		// the peer later goes offline. Keep Attempt for the receipt key.
		next.TurnID = ""
		next.CheckRestart = false
		if next.hasDispatchedTurn() && c.resumeAfterRestart && queueExecutionRestarted(next, v) {
			c.resumeRestartLocked(next)
		} else if next.hasDispatchedTurn() {
			c.failRunningLocked(next, views, "timed_out: no finished report within "+c.turnTimeout.String())
		} else if err := c.commitLocked("orphan turn absent", next); err != nil {
			slog.Warn("orphan release not persisted", "error", err)
		}
		return false
	}
	row, ok := c.orphanCandidate(it, v, now)
	if !ok || row.StopStarted || c.stopTurn == nil {
		return false
	}
	if row.LastEventAt.After(it.OrphanStop.LastEventAt) {
		// Never rebase a retry. A full new silence interval can authorize
		// a separate decision, journaled before the next scheduler pass.
		if v.FetchedAt.After(it.OrphanStop.RequestedAt) && now.Sub(*row.LastEventAt) >= c.stopAfter {
			if err := c.persistOrphanLocked(it, row, now); err != nil {
				slog.Warn("new orphan stop not persisted", "item_id", it.ID, "error", err)
			}
		}
		return false
	}
	if c.takeoverStops == nil {
		c.takeoverStops = make(map[string]bool)
	}
	c.takeoverStops[it.ID] = true
	return true
}

func (c *queueCenter) requestOrphanStop(ctx context.Context, snapshot *queueItem) {
	defer func() { c.mu.Lock(); delete(c.takeoverStops, snapshot.ID); c.mu.Unlock() }()
	views := c.views()
	c.mu.Lock()
	it := c.items[snapshot.ID]
	valid := it != nil && it.OrphanStop != nil && it.lane() == snapshot.lane() && it.Attempt == snapshot.Attempt && it.TurnID == snapshot.TurnID && *it.OrphanStop == *snapshot.OrphanStop
	if valid {
		row, ok := c.orphanCandidate(it, views[it.Instance], c.now())
		valid = ok && !row.StopStarted && row.LastEventAt.Equal(it.OrphanStop.LastEventAt)
	}
	c.mu.Unlock()
	if !valid || ctx.Err() != nil {
		return
	}
	stopCtx, cancel := context.WithTimeout(ctx, queueHTTPTimeout)
	defer cancel()
	err := c.stopTurn(stopCtx, it.Instance, queueStopRequest{ItemID: it.ID, Attempt: it.Attempt, TurnID: it.TurnID, LastEventAt: it.OrphanStop.LastEventAt})
	if err != nil && !errors.Is(err, errQueueStopPending) && !errors.Is(err, errQueueTurnChanged) {
		slog.Warn("orphan stop failed", "item_id", it.ID, "error", err)
	}
}

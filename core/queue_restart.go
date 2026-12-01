package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

const (
	queueProcessStartedHeader = "X-CC-Process-Started-At"
	queueRestartResumeLimit   = 2
	queueRestartLimitReason   = "重启自动续做已达 2 次，留待办等待人工处理"
)

var processStartedAt = time.Now().UTC()

func queueExecutionRestarted(it *queueItem, view queueView) bool {
	if it.StartedAt == nil || it.Attempt == "" || !view.Reachable || view.FetchedAt == nil ||
		view.ProcessStartedAt.IsZero() || !view.FetchedAt.After(*it.StartedAt) {
		return false
	}
	// Prefer a timestamp measured by the executor so the two timestamps
	// share a clock. Older persisted items only know when the center saw started.
	started := it.StartedAt
	if it.ExecutionStartedAt != nil {
		started = it.ExecutionStartedAt
	}
	if !view.ProcessStartedAt.After(*started) {
		return false
	}
	row, found := view.session(it.Project, it.SessionKey)
	return !found || row.ItemID != it.ID
}

func (c *queueCenter) checkRestartAfterDisconnectLocked(it *queueItem, view queueView) {
	if it.Status != queueStatusQueued || it.Executor != nil || !view.Reachable {
		return
	}
	if c.resumeAfterRestart && view.ProcessStartedAt.IsZero() {
		return
	}
	if c.resumeAfterRestart && queueExecutionRestarted(it, view) {
		c.resumeRestartLocked(it)
		return
	}
	next := it.clone()
	next.CheckRestart = false
	if err := c.commitLocked("restart check cleared", next); err != nil {
		slog.Error("queue restart check not persisted", "item_id", it.ID, "error", err)
	}
}

func (c *queueCenter) resumeRestartLocked(it *queueItem) bool {
	target := queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey}
	if it.Executor != nil {
		target = *it.Executor
	}
	if it.RestartResumes >= queueRestartResumeLimit {
		next := c.failedItem(it, queueRestartLimitReason)
		next.RetryHeld = true
		if !c.persistFailedItemLocked(next, queueRestartLimitReason) {
			return false
		}
		if c.notifyRestartLimit != nil {
			c.spawn(func() { c.notifyRestartLimit(target, it.ID) })
		}
		return true
	}

	next := c.failedItem(it, "lost-finish: executor restarted")
	next.assign(&target)
	next.DispatchedAt = nil
	next.RestartResumes++
	next.RestartPending = true
	next.note(c.now(), queueStatusQueued, fmt.Sprintf("restart resume %d", next.RestartResumes))
	if err := c.commitLocked("restart resume", next); err != nil {
		slog.Error("queue restart resume not persisted", "item_id", it.ID, "error", err)
		return false
	}
	c.signal()
	return true
}

type queueRestartLimitNotice struct {
	Project    string `json:"project"`
	SessionKey string `json:"session_key"`
	ItemID     string `json:"item_id"`
}

func (s *APIServer) handleRestartLimit(w http.ResponseWriter, r *http.Request) {
	var req queueRestartLimitNotice
	if !decodeQueueJSON(w, r, &req) {
		return
	}
	if req.Project == "" || req.SessionKey == "" || !validQueueItemID(req.ItemID) {
		queueHTTPError(w, http.StatusBadRequest, errors.New("project, session_key and item_id are required"))
		return
	}
	if err := s.postRestartLimit(r.Context(), req.Project, req.SessionKey, req.ItemID); err != nil {
		queueHTTPError(w, http.StatusServiceUnavailable, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *APIServer) postRestartLimit(ctx context.Context, project, sessionKey, itemID string) error {
	s.mu.RLock()
	engine := s.engines[project]
	s.mu.RUnlock()
	if engine == nil {
		return errors.New("project not found")
	}
	return engine.sendRestartNotice(ctx, sessionKey, fmt.Sprintf("【队列续做暂停】%s %s。", itemID, queueRestartLimitReason))
}

func (p *queueRemote) postRestartLimit(ctx context.Context, target queueSource, itemID string) error {
	res, err := p.postJSON(ctx, "/x/sessions/restart-limit", queueRestartLimitNotice{target.Project, target.SessionKey, itemID})
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return fmt.Errorf("executor returned HTTP %d", res.StatusCode)
	}
	return nil
}

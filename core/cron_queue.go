package core

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const cronQueueMinute = "20060102T1504"

type cronQueueDispatch struct {
	instance string
	enqueue  func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error)
}

func (s *APIServer) setCronQueue(queue *cronQueueDispatch) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, engine := range s.engines {
		engine.cronQueue.Store(queue)
	}
}

func cronQueuePrefix(key string) string {
	if !strings.HasPrefix(key, "cron:") {
		return ""
	}
	colon := strings.LastIndexByte(key, ':')
	if colon <= len("cron:") {
		return ""
	}
	if _, err := time.Parse(cronQueueMinute, key[colon+1:]); err != nil {
		return ""
	}
	return key[:colon+1]
}

func (p *queueRemote) enqueueCron(ctx context.Context, req queueEnqueueRequest) (queueEnqueueResponse, int, error) {
	res, err := p.postJSON(ctx, "/v1/queue/items", req)
	if err != nil {
		return queueEnqueueResponse{}, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(res.Body, 1024))
		return queueEnqueueResponse{}, res.StatusCode, fmt.Errorf("queue HTTP %d: %s", res.StatusCode, strings.TrimSpace(string(raw)))
	}
	var report queueEnqueueResponse
	if err := json.NewDecoder(res.Body).Decode(&report); err != nil {
		return queueEnqueueResponse{}, res.StatusCode, fmt.Errorf("decode cron enqueue acknowledgement: %w", err)
	}
	if !validQueueItemID(report.ID) {
		return queueEnqueueResponse{}, res.StatusCode, fmt.Errorf("queue returned no item ID")
	}
	return report, res.StatusCode, nil
}

func (e *Engine) cronAgentPrompt(prompt string) string {
	if strings.HasPrefix(prompt, "/") {
		parts := strings.Fields(prompt)
		if len(parts) != 0 {
			cmd := strings.ToLower(strings.TrimPrefix(parts[0], "/"))
			if skill := e.skills.Resolve(cmd); skill != nil {
				return BuildSkillInvocationPrompt(skill, parts[1:])
			}
		}
	}
	return prompt
}

func (e *Engine) tryQueueCron(job *CronJob, triggeredAt time.Time) (bool, error) {
	queue := e.cronQueue.Load()
	if queue == nil || queue.instance == "" {
		slog.Warn("cron: queue unavailable; executing locally", "job", job.ID, "reason", "queue executor instance not configured")
		return false, nil
	}
	// Register a lane before enqueueing, including jobs that run before the
	// first chat message after a restart.
	_, manager := e.sessionContextForKey(job.SessionKey)
	manager.GetOrCreateActive(job.SessionKey)
	silent := job.Silent != nil && *job.Silent
	newSession := job.UsesNewSessionPerRun()
	if e.cronScheduler != nil {
		silent = e.cronScheduler.IsSilent(job)
		newSession = e.cronScheduler.UsesNewSession(job)
	}
	title := strings.TrimSpace(job.Description)
	if title == "" {
		title, _, _ = strings.Cut(strings.TrimSpace(job.Prompt), "\n")
	}
	line := "cron:" + job.ID
	req := queueEnqueueRequest{
		IdempotencyKey: line + ":" + triggeredAt.UTC().Format(cronQueueMinute),
		Executor:       &queueSource{Instance: queue.instance, Project: job.Project, SessionKey: job.SessionKey},
		// Patrols can read queued P2 receipts in the same turn.
		Priority: "P1", Prompt: e.cronAgentPrompt(job.Prompt), Title: title, Line: line,
		BoardSnapshot: job.QueueBoardSnapshot, NewSession: newSession,
		Visible: &queueVisible{PostToChat: !silent && !job.Mute, Mute: job.Mute},
	}
	report, status, err := queue.enqueue(e.ctx, req)
	if err == nil {
		slog.Info("cron: queued", "job", job.ID, "item_id", report.ID, "reused", status == http.StatusOK)
		return true, nil
	}
	if e.ctx.Err() != nil {
		return true, e.ctx.Err()
	}
	if status == 0 || status >= http.StatusInternalServerError {
		slog.Warn("cron: queue unavailable; executing locally", "job", job.ID, "error", err)
		return false, nil
	}
	return true, fmt.Errorf("enqueue cron %s: %w", job.ID, err)
}

// reuseCronLocked records the latest minute covered by a pending patrol.
// A retry of a covered minute still deduplicates after that patrol starts.
func (c *queueCenter) reuseCronLocked(it *queueItem, lane []*queueItem, prefix string) (*queueItem, error) {
	key := it.IdempotencyKey
	for _, current := range c.items {
		if current.lane() == it.lane() && current.CronCoveredThrough >= key &&
			current.IdempotencyKey < key && cronQueuePrefix(current.IdempotencyKey) == prefix {
			return current, nil
		}
	}
	for _, pending := range lane {
		if pending.Kind != queueKindOrder || pending.StartedAt != nil || pending.ExecutionStartedAt != nil ||
			cronQueuePrefix(pending.IdempotencyKey) != prefix || !c.queueItemDispatchableLocked(pending) {
			continue
		}
		if key > pending.IdempotencyKey && key > pending.CronCoveredThrough {
			next := pending.clone()
			next.CronCoveredThrough = key
			if err := c.commitLocked("cron trigger covered by pending item", next); err != nil {
				return nil, err
			}
			pending = next
		}
		slog.Info("cron: reusing pending queue item", "item_id", pending.ID, "key", key)
		return pending, nil
	}
	return nil, nil
}

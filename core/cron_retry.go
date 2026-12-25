package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

type cronRetryPolicy struct {
	backoff []time.Duration
	window  time.Duration
}

func defaultCronRetry() cronRetryPolicy {
	return cronRetryPolicy{
		backoff: []time.Duration{3 * time.Second, 6 * time.Second, 12 * time.Second, 20 * time.Second},
		window:  55 * time.Second,
	}
}

func parseCronRetry(backoff, window string) (cronRetryPolicy, error) {
	backoff, window = strings.TrimSpace(backoff), strings.TrimSpace(window)
	p := defaultCronRetry()
	if window != "" {
		d, err := time.ParseDuration(window)
		if err != nil {
			return p, fmt.Errorf("queue_center.cron_retry_window: %w", err)
		}
		if d <= 0 || d > 5*time.Minute {
			return p, errors.New("queue_center.cron_retry_window must be positive and at most 5m")
		}
		p.window = d
	}
	if backoff == "off" {
		return cronRetryPolicy{}, nil
	}
	if backoff != "" {
		p.backoff = nil
		for _, raw := range strings.Split(backoff, ",") {
			d, err := time.ParseDuration(strings.TrimSpace(raw))
			if err != nil {
				return p, fmt.Errorf("queue_center.cron_retry_backoff: %w", err)
			}
			if d <= 0 || len(p.backoff) >= 8 {
				return p, errors.New("queue_center.cron_retry_backoff must be off or 1-8 positive durations")
			}
			p.backoff = append(p.backoff, d)
		}
	}
	if p.backoff[0] >= p.window {
		return p, errors.New("queue_center.cron_retry_window must exceed the first delay")
	}
	return p, nil
}

// Immutable once committed. A zero NextAt releases the item to the normal
// scheduler and pauses the offline retry budget clock so healthy lane wait
// time is not charged against cron_retry_window if connectivity flaps again
// before dispatch.
type cronRetryState struct {
	StartedAt        time.Time     `json:"started_at"`
	EpisodeStartedAt time.Time     `json:"episode_started_at,omitempty"`
	Deadline         time.Time     `json:"deadline"`
	NextAt           time.Time     `json:"next_at"`
	Attempts         int           `json:"attempts"`
	EpisodeAttempts  int           `json:"episode_attempts,omitempty"`
	OfflineSpent     time.Duration `json:"offline_spent,omitempty"`
}

// normalizedActive returns a value copy with legacy active JSON fields
// (written by older binaries without EpisodeStartedAt/EpisodeAttempts)
// normalized. Never mutates a committed *cronRetryState in place.
func (s cronRetryState) normalizedActive() cronRetryState {
	if s.OfflineSpent < 0 {
		s.OfflineSpent = 0
	}
	if s.EpisodeStartedAt.IsZero() {
		s.EpisodeStartedAt = s.StartedAt
		s.EpisodeAttempts = s.Attempts
	}
	return s
}

func (s cronRetryState) totalOffline(now time.Time) time.Duration {
	norm := s.normalizedActive()
	elapsed := now.Sub(norm.EpisodeStartedAt)
	if elapsed < 0 {
		elapsed = 0
	}
	return norm.OfflineSpent + elapsed
}

func (c *queueCenter) maxTotalCronAttempts() int {
	return len(c.cronRetry.backoff) * 2
}

func (it *queueItem) waitingForProbe() bool {
	return it.CronRetry != nil && !it.CronRetry.NextAt.IsZero()
}

func (v queueView) offlineForCron() bool {
	return v.Known && !v.uninitialized() && !v.Reachable && !v.probeRejected
}

func allCronTargetsOffline(targets []queueSource, views map[string]queueView) bool {
	for _, target := range targets {
		if !views[target.Instance].offlineForCron() {
			return false
		}
	}
	return len(targets) > 0
}

// Only confirmed offline snapshots for known instances qualify. In particular,
// cronFallbackReason also maps rejections and uncertain starts to unreachable.
// Replaying those on the primary could duplicate work.
func (c *queueCenter) deferOfflineCron(it *queueItem, views map[string]queueView) bool {
	if len(c.cronRetry.backoff) == 0 || !it.hasFallback() || cronQueuePrefix(it.IdempotencyKey) == "" ||
		!allCronTargetsOffline(it.fallbackCandidates(), views) {
		return false
	}
	for _, ev := range it.FallbackHistory {
		if ev.Reason != queueReasonExecutorUnavail || !ev.OfflineBeforeDispatch {
			return false
		}
	}
	now := c.now()
	maxTotal := c.maxTotalCronAttempts()
	firstDelay := c.cronRetry.backoff[0]
	var state cronRetryState
	var remaining time.Duration
	if it.CronRetry == nil {
		state = cronRetryState{StartedAt: now, EpisodeStartedAt: now, Deadline: now.Add(c.cronRetry.window)}
		remaining = c.cronRetry.window
	} else {
		state = *it.CronRetry
		if !state.NextAt.IsZero() {
			return false
		}
		if state.OfflineSpent < 0 {
			state.OfflineSpent = 0
		}
		if !state.Deadline.IsZero() {
			remaining = state.Deadline.Sub(now)
			if remaining > c.cronRetry.window {
				remaining = c.cronRetry.window
			}
			if remaining > 0 {
				state.OfflineSpent = c.cronRetry.window - remaining
			}
		} else {
			remaining = c.cronRetry.window - state.OfflineSpent
		}
		state.EpisodeStartedAt = now
		state.EpisodeAttempts = 0
		state.Deadline = now.Add(remaining)
	}
	if state.Attempts >= maxTotal || remaining <= firstDelay {
		if it.CronRetry != nil {
			it.note(now, it.Status, fmt.Sprintf("cron retry budget exhausted: attempts=%d/%d offline_spent=%s remaining=%s",
				state.Attempts, maxTotal, state.OfflineSpent.Round(time.Millisecond), max(remaining, 0).Round(time.Millisecond)))
		}
		return false
	}
	state.NextAt = now.Add(firstDelay)
	it.CronRetry = &state
	return true
}

// Called under c.mu by step. No sleeping workers, and at most one in-flight
// probe per durable item. The center lifetime owns accepted jobs, not the
// enqueue request (whose context ends as soon as the HTTP response is sent).
func (c *queueCenter) claimCronProbeLocked(ctx context.Context, it *queueItem, now time.Time) func() {
	state := it.CronRetry
	norm := state.normalizedActive()
	if ctx.Err() != nil || c.cronProbes[it.ID] != nil ||
		(now.Before(state.NextAt) && now.Before(state.Deadline)) {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	c.cronProbes[it.ID] = cancel
	c.cronWG.Add(1)
	return func() {
		defer c.cronWG.Done()
		defer cancel()
		var views map[string]queueView
		halted, haltErr := c.isItemGroupHalted(it)
		remaining := state.Deadline.Sub(c.now())
		if ctx.Err() == nil && !halted && haltErr == nil && remaining > 0 &&
			norm.Attempts < c.maxTotalCronAttempts() && norm.EpisodeAttempts < len(c.cronRetry.backoff) && c.probeCron != nil {
			if remaining > queueHTTPTimeout {
				remaining = queueHTTPTimeout
			}
			probeCtx, stop := context.WithTimeout(ctx, remaining)
			views = c.probeCron(probeCtx, it.fallbackCandidates())
			stop()
		}

		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.cronProbes, it.ID)
		current := c.items[it.ID]
		// A covered minute or title edit may have advanced Revision. Keep it,
		// but reject results after cancellation, reassignment or a new retry.
		if ctx.Err() != nil || current == nil || current.CronRetry != state || !c.queueItemPendingLocked(current) {
			return
		}
		if err := c.applyCronProbeLocked(current, views, halted, haltErr); err != nil {
			slog.Error("queue cron probe not persisted", "item_id", it.ID, "error", err)
		}
	}
}

func cronProbeSummary(targets []queueSource, views map[string]queueView) string {
	var summary []string
	for _, target := range targets {
		v := views[target.Instance]
		row, found := v.session(target.Project, target.SessionKey)
		status := "offline"
		switch {
		case !v.Known:
			status = "unknown"
		case v.probeRejected:
			status = "rejected"
		case v.Reachable && !found:
			status = "session_not_found"
		case row.Halted:
			status = "halted"
		case v.Reachable:
			status = "reachable"
		}
		summary = append(summary, queueTargetLabel(target)+"="+status)
	}
	return strings.Join(summary, ", ")
}

func (c *queueCenter) applyCronProbeLocked(it *queueItem, views map[string]queueView, halted bool, haltErr error) error {
	next := it.clone()
	state := it.CronRetry.normalizedActive()
	now := c.now()
	totalOffline := state.totalOffline(now)
	targets := it.fallbackCandidates()
	// failedItem clears Executor. Preserve the original route even if the
	// very first probe aborts or all targets remain offline.
	if next.PrimaryExecutor == nil && len(targets) > 0 {
		primary := targets[0]
		next.PrimaryExecutor = &primary
	}
	abort := func(detail string) error {
		next.FallbackAlert = "fallback aborted: " + detail
		return c.finishLocked(c.failedItem(next, next.FallbackAlert), next.FallbackAlert)
	}
	// A failed preflight skipped the probe. Never reinterpret it as
	// exhaustion by reading a potentially changed stop marker again.
	if haltErr != nil {
		return abort("cannot check group stop marker")
	}
	if halted {
		return abort("group is stopped")
	}
	var events []queueFallbackEvent
	if views != nil {
		state.Attempts++
		state.EpisodeAttempts++
		// All I/O is complete. Re-check stop markers and prefer the primary
		// regardless of which peer replied first.
		idx, skipped, _, _, err := c.selectFallbackTarget(it, views, false)
		events = skipped
		next.note(now, next.Status, fmt.Sprintf("cron probe #%d elapsed=%s %s", state.Attempts, totalOffline.Round(time.Millisecond), cronProbeSummary(targets, views)))
		switch {
		case err != nil:
			return abort(err.Error())
		case idx >= 0:
			target := targets[idx]
			alreadyFallback := idx > 0 && it.FallbackIndex == idx && it.Executor != nil && *it.Executor == target && it.FallbackAlert != ""
			state.OfflineSpent = totalOffline
			state.NextAt = time.Time{}
			state.Deadline = time.Time{}
			state.EpisodeStartedAt = time.Time{}
			state.EpisodeAttempts = 0
			next.CronRetry = &state
			next.assign(&target)
			if next.lane() != it.lane() {
				next.clearDirectPreempt()
			}
			next.FallbackIndex = idx
			// All prior skips are pre-dispatch offline observations. Replace
			// them with this round's route, retaining probe details in History.
			next.FallbackHistory = skipped
			if idx == 0 {
				next.FallbackAlert = ""
			} else if !alreadyFallback {
				next.FallbackAlert = formatFallbackSwitchHistoryAlert(next, skipped, target)
			}
			if err := c.commitLocked("cron probe recovered", next); err != nil {
				return err
			}
			if idx > 0 && !alreadyFallback {
				c.emitFallbackAlertLocked(next, next.FallbackAlert, []queueSource{target}, next.Visible != nil && next.Visible.Mute)
			}
			c.cronRecoveredAt = time.Now()
			c.signal()
			return nil
		case allCronTargetsOffline(targets, views) && state.Attempts < c.maxTotalCronAttempts() && state.EpisodeAttempts < len(c.cronRetry.backoff) && now.Before(state.Deadline):
			state.NextAt = now.Add(c.cronRetry.backoff[state.EpisodeAttempts])
			next.CronRetry = &state
			return c.commitLocked("cron probe offline", next)
		}
	}
	if len(events) == 0 {
		for _, target := range targets {
			events = append(events, queueFallbackEvent{At: now, From: target, Reason: queueReasonExecutorUnavail})
		}
	}
	next.FallbackHistory = events
	reason := formatFallbackExhaustedAlert(next, next.FallbackHistory)
	alert := fmt.Sprintf("%s (cron probes=%d elapsed=%s)", reason, state.Attempts, totalOffline.Round(time.Millisecond))
	next.FallbackAlert = alert
	next = c.failedItem(next, alert)
	if err := c.finishLocked(next, alert); err != nil {
		return err
	}
	slog.Error("queue cron fallback exhausted after probe", "item_id", next.ID, "alert", alert)
	c.emitFallbackAlertLocked(next, alert, c.reachableAlertTargetsLocked(next, views), next.Visible != nil && next.Visible.Mute)
	return nil
}

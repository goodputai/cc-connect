package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	queueReasonBotNotInChat      = "bot_not_in_chat"
	queueReasonQuotaExceeded     = "quota_exceeded"
	queueReasonModelUnavailable  = "model_unavailable"
	queueReasonEmptyResponse     = "empty_response"
	queueReasonExecutorUnavail   = "executor_unreachable"
	queueReasonFallbackExhausted = "fallback_exhausted"
	queueStandaloneQuotaMaxLen   = 280
)

type queueFallbackEvent struct {
	At                    time.Time    `json:"at"`
	From                  queueSource  `json:"from"`
	To                    *queueSource `json:"to,omitempty"`
	Reason                string       `json:"reason"`
	Detail                string       `json:"detail,omitempty"`
	OfflineBeforeDispatch bool         `json:"offline_before_dispatch,omitempty"`
}

type queueNoticeRequest struct {
	Project    string `json:"project"`
	SessionKey string `json:"session_key"`
	Text       string `json:"text"`
}

// isBotNotInChatError detects platform errors indicating the bot is no longer
// a member of the target chat (e.g. Feishu OpenAPI code=230002).
func isBotNotInChatError(err error) bool {
	if err == nil {
		return false
	}
	return isBotNotInChatText(err.Error())
}

func isBotNotInChatText(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	if strings.Contains(lower, "code=230002") ||
		strings.Contains(lower, "code: 230002") ||
		strings.Contains(lower, `"code":230002`) ||
		strings.Contains(lower, `"code": 230002`) ||
		strings.Contains(lower, "bot/user can not be out of the chat") {
		return true
	}
	return strings.Contains(lower, "230002") &&
		(strings.Contains(lower, "out of the chat") || strings.Contains(lower, "not in chat") || strings.Contains(lower, "not in the chat"))
}

func isQuotaOrRateLimitText(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, needle := range []string{
		"individual quota reached",
		"quota reached",
		"quota exceeded",
		"insufficient_quota",
		"resource_exhausted",
		"rate_limit_exceeded",
		"rate_limit_error",
		"rate limit exceeded",
		"too many requests",
		"http 429",
		"status 429",
		"status=429",
		"code=429",
		"code: 429",
		`"code":429`,
		`"code": 429`,
		`"status":429`,
		`"status": 429`,
		"error 429",
		"api error: 429",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func hasCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func isJSONQuotaError(trimmed, lower string) bool {
	if len(trimmed) > 512 || hasCJK(trimmed) {
		return false
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || len(obj) == 0 {
		return false
	}
	if okVal, hasOK := obj["ok"]; hasOK {
		if b, isBool := okVal.(bool); isBool && b {
			return false
		}
	}
	if okVal, hasSuccess := obj["success"]; hasSuccess {
		if b, isBool := okVal.(bool); isBool && b {
			return false
		}
	}
	if statusStr, ok := obj["status"].(string); ok {
		s := strings.ToLower(strings.TrimSpace(statusStr))
		if s == "ok" || s == "healthy" || s == "success" || s == "pass" {
			return false
		}
	}
	checkCode429 := func(m map[string]any) bool {
		for _, k := range []string{"code", "status", "status_code", "http_status"} {
			v, exists := m[k]
			if !exists || v == nil {
				continue
			}
			switch tv := v.(type) {
			case float64:
				if int(tv) == http.StatusTooManyRequests {
					return true
				}
			case string:
				if strings.TrimSpace(tv) == "429" {
					return true
				}
			}
		}
		return false
	}
	has429Code := checkCode429(obj)
	hasErrPayload := false
	if rawErr, exists := obj["error"]; exists && rawErr != nil {
		switch tv := rawErr.(type) {
		case string:
			if strings.TrimSpace(tv) != "" {
				hasErrPayload = true
			}
		case bool:
			if tv {
				hasErrPayload = true
			}
		case map[string]any:
			if len(tv) > 0 {
				hasErrPayload = true
				if checkCode429(tv) {
					has429Code = true
				}
			}
		}
	}
	if has429Code {
		return true
	}
	return hasErrPayload && isQuotaOrRateLimitText(lower)
}

// isStandaloneQuotaError detects raw provider/CLI quota or 429 error envelopes
// emitted as the entire final reply text. Callers must pass the full untruncated
// response on the executor side; never call this on truncated tails.
func isStandaloneQuotaError(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" || hasCJK(trimmed) {
		return false
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(trimmed, "{") {
		return isJSONQuotaError(trimmed, lower)
	}
	if len(trimmed) > queueStandaloneQuotaMaxLen || strings.Count(trimmed, "\n") > 2 {
		return false
	}
	if !isQuotaOrRateLimitText(lower) {
		return false
	}
	for _, exact := range []string{
		"individual quota reached",
		"quota exceeded",
		"insufficient_quota",
		"resource_exhausted",
		"rate limit exceeded",
		"rate_limit_exceeded",
		"too many requests",
	} {
		if lower == exact || strings.HasPrefix(lower, exact+":") || strings.HasPrefix(lower, exact+" ") || strings.HasPrefix(lower, exact+".") {
			return true
		}
	}
	for _, prefix := range []string{
		"error:",
		"error ",
		"api error",
		"http 429",
		"429 ",
		"status 429",
		"rpc error:",
		"failed:",
		"request failed",
		"[error",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func isEmptyResponseText(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	return lower == queueReasonEmptyResponse ||
		strings.HasPrefix(lower, queueReasonEmptyResponse+":") ||
		strings.Contains(lower, "produced an empty response")
}

func isModelUnavailableText(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	return strings.Contains(lower, "invalid model selection") || strings.Contains(lower, "is not recognized as a known model or custom model in settings") ||
		(strings.Contains(lower, "unknown model key model_placeholder_") && strings.Contains(lower, "model not found")) || strings.Contains(lower, "timeout waiting for cascade to start running")
}
func compactModelUnavailableDetail(text string) string {
	s := strings.TrimSpace(text)
	lines := strings.Split(s, "\n")
	for i := 1; i < len(lines); i++ {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(lines[i])), "available models:") {
			lines, s = lines[:i], strings.TrimSpace(strings.Join(lines[:i], "\n"))
			break
		}
	}
	if len([]rune(s)) <= finalReplyTailRunes || isModelUnavailableText(finalReplyTail(s)) {
		return s
	}
	var matched, placeholderLine, notFoundLine string
	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if isModelUnavailableText(line) {
			matched = line
			break
		}
		if placeholderLine == "" && strings.Contains(strings.ToLower(line), "unknown model key model_placeholder_") {
			placeholderLine = line
		}
		if notFoundLine == "" && strings.Contains(strings.ToLower(line), "model not found") {
			notFoundLine = line
		}
	}
	if matched != "" {
		s = matched
	} else if placeholderLine != "" && notFoundLine != "" {
		s = placeholderLine + "; " + notFoundLine
	}
	r := []rune(s)
	if len(r) <= finalReplyTailRunes {
		return s
	}
	start := 0
	for _, needle := range []string{"invalid model selection", "is not recognized as a known model or custom model in settings", "unknown model key model_placeholder_", "timeout waiting for cascade to start running"} {
		if bidx := strings.Index(strings.ToLower(s), needle); bidx >= 0 {
			if runePos := utf8.RuneCountInString(strings.ToLower(s)[:bidx]); runePos <= len(r) {
				start = runePos
			}
			break
		}
	}
	if start+finalReplyTailRunes > len(r) {
		start = len(r) - finalReplyTailRunes
	}
	return string(r[start : start+finalReplyTailRunes])
}

// cronFallbackReason classifies a failure reason/detail into a canonical fallback
// trigger category. Returns ("", false) when the failure should not trigger failover.
func cronFallbackReason(reason, detail string) (string, bool) {
	r := strings.TrimSpace(reason)
	rLower := strings.ToLower(r)
	switch {
	case rLower == "agent_process_exited":
		if d := strings.TrimSpace(detail); d == "" || strings.EqualFold(d, r) {
			return queueReasonEmptyResponse, true
		}
		return "", false
	case rLower == queueReasonBotNotInChat || isBotNotInChatText(r) || isBotNotInChatText(detail):
		return queueReasonBotNotInChat, true
	case rLower == queueReasonQuotaExceeded || strings.HasPrefix(rLower, queueReasonQuotaExceeded+":") ||
		isQuotaOrRateLimitText(r) || isQuotaOrRateLimitText(detail):
		return queueReasonQuotaExceeded, true
	case rLower == queueReasonModelUnavailable ||
		strings.HasPrefix(rLower, queueReasonModelUnavailable+":") ||
		isModelUnavailableText(r) || isModelUnavailableText(detail):
		return queueReasonModelUnavailable, true
	case isEmptyResponseText(r) || isEmptyResponseText(detail):
		return queueReasonEmptyResponse, true
	case rLower == queueReasonExecutorUnavail ||
		rLower == "dispatch_failed" ||
		rLower == "lost-finish: executor unreachable" ||
		rLower == "lost-finish: executor unknown" ||
		rLower == "session_not_found" ||
		rLower == "executor_unavailable" ||
		strings.HasPrefix(rLower, "rejected by executor:"):
		return queueReasonExecutorUnavail, true
	default:
		return "", false
	}
}

func queueTargetEqual(a, b queueSource) bool {
	return a.Instance == b.Instance && a.Project == b.Project && a.SessionKey == b.SessionKey
}

func queueTargetLabel(src queueSource) string {
	return fmt.Sprintf("%s/%s", src.Instance, src.Project)
}

func validateQueueFallbackExecutors(primary *queueSource, fallbacks []queueSource) error {
	if len(fallbacks) == 0 {
		return nil
	}
	if primary == nil || !queueTargetValid(primary) {
		return errors.New("fallback_executors requires a valid primary executor")
	}
	seen := make([]queueSource, 0, len(fallbacks)+1)
	seen = append(seen, *primary)
	for i, fb := range fallbacks {
		if !queueTargetValid(&fb) {
			return fmt.Errorf("fallback_executors[%d] requires instance, project and session_key", i)
		}
		for _, prev := range seen {
			if queueTargetEqual(prev, fb) {
				return fmt.Errorf("fallback_executors[%d] duplicates an earlier executor target (%s)", i, queueTargetLabel(fb))
			}
		}
		seen = append(seen, fb)
	}
	return nil
}

func (it *queueItem) fallbackCandidates() []queueSource {
	primary := it.PrimaryExecutor
	if primary == nil {
		primary = it.Executor
	}
	if primary == nil {
		return nil
	}
	out := make([]queueSource, 0, 1+len(it.FallbackExecutors))
	out = append(out, *primary)
	out = append(out, it.FallbackExecutors...)
	return out
}

func (it *queueItem) hasFallback() bool {
	return len(it.FallbackExecutors) > 0
}

func (it *queueItem) fallbackLabel() string {
	if s := strings.TrimSpace(it.Title); s != "" {
		return s
	}
	if s := strings.TrimSpace(it.Line); s != "" {
		return s
	}
	return it.ID
}

func formatFallbackSwitchAlert(it *queueItem, from, to queueSource, reason, detail string) string {
	why := reason
	if d := strings.TrimSpace(detail); d != "" && !strings.EqualFold(d, reason) {
		why = fmt.Sprintf("%s: %s", reason, truncateQueueTail(d, 160))
	}
	return fmt.Sprintf("【定时任务降级】%s (%s) 实例 %s 失败（%s），已自动切换至备用实例 %s 执行。",
		it.fallbackLabel(), it.ID, queueTargetLabel(from), why, queueTargetLabel(to))
}

func formatFallbackExhaustedAlert(it *queueItem, history []queueFallbackEvent) string {
	parts := make([]string, 0, len(history))
	for _, ev := range history {
		entry := fmt.Sprintf("%s(%s)", queueTargetLabel(ev.From), ev.Reason)
		if d := strings.TrimSpace(ev.Detail); d != "" && !strings.EqualFold(d, ev.Reason) {
			entry = fmt.Sprintf("%s(%s: %s)", queueTargetLabel(ev.From), ev.Reason, truncateQueueTail(d, 100))
		}
		parts = append(parts, entry)
	}
	return fmt.Sprintf("【定时任务全链路失败】%s (%s) 主备实例均执行失败：%s",
		it.fallbackLabel(), it.ID, strings.Join(parts, " -> "))
}

func formatFallbackSwitchHistoryAlert(it *queueItem, skipped []queueFallbackEvent, to queueSource) string {
	if len(skipped) <= 1 {
		if len(skipped) == 1 {
			return formatFallbackSwitchAlert(it, skipped[0].From, to, skipped[0].Reason, skipped[0].Detail)
		}
		return fmt.Sprintf("【定时任务降级】%s (%s) 已自动切换至备用实例 %s 执行。", it.fallbackLabel(), it.ID, queueTargetLabel(to))
	}
	parts := make([]string, 0, len(skipped))
	for _, ev := range skipped {
		entry := fmt.Sprintf("%s(%s)", queueTargetLabel(ev.From), ev.Reason)
		if d := strings.TrimSpace(ev.Detail); d != "" && !strings.EqualFold(d, ev.Reason) {
			entry = fmt.Sprintf("%s(%s: %s)", queueTargetLabel(ev.From), ev.Reason, truncateQueueTail(d, 80))
		}
		parts = append(parts, entry)
	}
	return fmt.Sprintf("【定时任务降级】%s (%s) 前序实例均不可用（%s），已自动切换至备用实例 %s 执行。",
		it.fallbackLabel(), it.ID, strings.Join(parts, " -> "), queueTargetLabel(to))
}

func truncateQueueTail(s string, maxRunes int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxRunes <= 0 {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "..."
}

func (c *queueCenter) isItemGroupHalted(it *queueItem) (bool, error) {
	if it == nil {
		return false, nil
	}
	seen := make(map[string]bool, 2)
	check := func(sessionKey string) (bool, error) {
		if sessionKey == "" || seen[sessionKey] {
			return false, nil
		}
		seen[sessionKey] = true
		return c.halt(sessionKey)
	}
	if halted, err := check(it.SessionKey); err != nil || halted {
		return halted, err
	}
	if it.PrimaryExecutor != nil {
		if halted, err := check(it.PrimaryExecutor.SessionKey); err != nil || halted {
			return halted, err
		}
	}
	return false, nil
}

func (v queueView) uninitialized() bool {
	return v.Known && !v.Reachable && v.FetchedAt == nil && v.UnreachableSince == nil
}

// checkFallbackCandidate evaluates whether a single executor target is healthy
// and ready to run. It returns http.StatusLocked when the target group is halted
// so callers never bypass stop-group-work via fallback.
func (c *queueCenter) checkFallbackCandidate(it *queueItem, views map[string]queueView, src *queueSource, allowProbe bool) (int, string, error) {
	halted, err := c.halt(src.SessionKey)
	if err != nil {
		return http.StatusServiceUnavailable, "halt_check_failed", errors.New("cannot check group stop marker")
	}
	if halted {
		return http.StatusLocked, "group_halted", errors.New("group is stopped")
	}
	view, known := views[src.Instance]
	if !known || !view.Known {
		return http.StatusNotFound, queueReasonExecutorUnavail, errors.New("instance not found")
	}
	if view.uninitialized() {
		return http.StatusServiceUnavailable, "fleet_warming", errors.New("executor status unavailable")
	}
	if !view.Reachable {
		return http.StatusServiceUnavailable, queueReasonExecutorUnavail, errors.New("executor unreachable")
	}
	if row, ok := view.session(src.Project, src.SessionKey); ok {
		if row.Halted {
			return http.StatusLocked, "group_halted", errors.New("group is stopped")
		}
		return http.StatusOK, "", nil
	}
	if allowProbe && c.probeInboundTarget != nil &&
		(strings.HasPrefix(it.IdempotencyKey, "bot:") || cronQueuePrefix(it.IdempotencyKey) != "") {
		found, probeErr := c.probeInboundTarget(src)
		if probeErr != nil {
			return http.StatusServiceUnavailable, queueReasonExecutorUnavail, fmt.Errorf("inbound executor session lookup: %w", probeErr)
		}
		if found {
			return http.StatusOK, "", nil
		}
	}
	return http.StatusNotFound, "session_not_found", errQueueSessionNotFound
}

// selectFallbackTarget picks the first healthy candidate in
// [primary, fallback_executors...]. A fresh view never needs an inbound lookup.
// Returns (selectedIdx, history, allUnavailable, httpCode, err).
// When allUnavailable is true, err is nil and history contains the failure
// reason for every candidate so enqueue can persist a visible failed item.
func (c *queueCenter) selectFallbackTarget(it *queueItem, views map[string]queueView, allowProbe bool) (int, []queueFallbackEvent, bool, int, error) {
	candidates := it.fallbackCandidates()
	now := c.now()
	var events []queueFallbackEvent
	for idx := range candidates {
		cand := candidates[idx]
		code, reason, err := c.checkFallbackCandidate(it, views, &cand, allowProbe)
		if code == http.StatusLocked || reason == "halt_check_failed" || reason == "fleet_warming" {
			return -1, nil, false, code, err
		}
		if err == nil {
			if idx > 0 {
				to := cand
				for i := range events {
					if i == len(events)-1 {
						events[i].To = &to
					}
				}
			}
			return idx, events, false, http.StatusOK, nil
		}
		events = append(events, queueFallbackEvent{
			At:                    now,
			From:                  cand,
			Reason:                reason,
			Detail:                err.Error(),
			OfflineBeforeDispatch: views[cand.Instance].offlineForCron(),
		})
	}
	return -1, events, true, http.StatusServiceUnavailable, nil
}

// failOrFallbackLocked either switches a fallback-enabled item to its next
// healthy executor or commits terminal exhaustion with visible failure alerts.
// Must be called with c.mu held. Returns (handled, err).
func (c *queueCenter) failOrFallbackLocked(it *queueItem, views map[string]queueView, triggerReason, detail, tail, replyMsgID string) (bool, error) {
	if !it.hasFallback() {
		return false, nil
	}
	canonical, ok := cronFallbackReason(triggerReason, detail)
	if !ok {
		return false, nil
	}
	now := c.now()
	from := *it.Executor
	next := it.clone()
	if next.PrimaryExecutor == nil {
		orig := from
		next.PrimaryExecutor = &orig
	}
	// Clear per-attempt runtime fields before deciding switch vs exhaustion.
	next.DispatchedAt, next.StartedAt, next.ExecutionStartedAt = nil, nil, nil
	next.TurnID, next.Attempt = "", ""
	next.RestartPending, next.CheckRestart = false, false
	next.CoalescedCompletions = nil
	next.clearStall()

	var skipped []queueFallbackEvent
	skipped = append(skipped, queueFallbackEvent{
		At:                    now,
		From:                  from,
		Reason:                canonical,
		Detail:                truncateQueueTail(firstNonEmpty(detail, triggerReason), 240),
		OfflineBeforeDispatch: it.Status == queueStatusQueued && views[from.Instance].offlineForCron(),
	})

	// Never bypass group halt (or fail-open on halt-check error) via fallback.
	if halted, haltErr := c.isItemGroupHalted(next); haltErr != nil || halted {
		next.FallbackHistory = append(next.FallbackHistory, skipped...)
		abortReason := "fallback aborted: group is stopped"
		if haltErr != nil {
			abortReason = "fallback aborted: cannot check group stop marker"
		}
		next = c.failedItem(next, abortReason)
		next.FallbackAlert = abortReason
		if tail != "" {
			next.Tail = finalReplyTail(tail)
		}
		if replyMsgID != "" {
			next.ReplyMessageID = replyMsgID
		}
		err := c.finishLocked(next, abortReason)
		return true, err
	}

	for idx := it.FallbackIndex + 1; idx <= len(it.FallbackExecutors); idx++ {
		cand := it.FallbackExecutors[idx-1]
		code, skipReason, checkErr := c.checkFallbackCandidate(next, views, &cand, false)
		if code == http.StatusLocked || skipReason == "halt_check_failed" {
			// Respect group stop marker fail-closed: never bypass halt via fallback.
			next.FallbackHistory = append(next.FallbackHistory, skipped...)
			haltReason := "fallback aborted: group is stopped"
			if skipReason == "halt_check_failed" {
				haltReason = "fallback aborted: cannot check group stop marker"
			}
			next = c.failedItem(next, haltReason)
			next.FallbackAlert = haltReason
			if tail != "" {
				next.Tail = finalReplyTail(tail)
			}
			if replyMsgID != "" {
				next.ReplyMessageID = replyMsgID
			}
			err := c.finishLocked(next, haltReason)
			return true, err
		}
		if checkErr != nil && skipReason != "fleet_warming" {
			skipped = append(skipped, queueFallbackEvent{
				At:                    now,
				From:                  cand,
				Reason:                skipReason,
				Detail:                checkErr.Error(),
				OfflineBeforeDispatch: views[cand.Instance].offlineForCron(),
			})
			continue
		}
		// Found healthy fallback target!
		to := cand
		skipped[len(skipped)-1].To = &to
		next.FallbackHistory = append(next.FallbackHistory, skipped...)
		next.FallbackIndex = idx
		next.assign(&to)
		if next.lane() != it.lane() {
			next.clearDirectPreempt()
		}
		next.Status = queueStatusQueued
		next.Result = ""
		next.FinishedAt = nil
		next.LastError = ""
		next.Reason = ""
		alert := formatFallbackSwitchHistoryAlert(next, skipped, to)
		next.FallbackAlert = alert
		next.note(now, queueStatusQueued, fmt.Sprintf("fallback %s -> %s (%s)", queueTargetLabel(from), queueTargetLabel(to), canonical))
		if err := c.commitLocked("fallback switched", next); err != nil {
			return true, err
		}
		slog.Warn("queue cron fallback switched",
			"item_id", next.ID,
			"from", queueTargetLabel(from),
			"to", queueTargetLabel(to),
			"reason", canonical,
			"detail", truncateQueueTail(detail, 160),
		)
		c.signal()
		mute := next.Visible != nil && next.Visible.Mute
		c.emitFallbackAlertLocked(next, alert, []queueSource{to}, mute)
		return true, nil
	}

	// Only a queued, pre-dispatch loss of connectivity may retry the
	// primary. Never replay a started or ambiguously accepted turn.
	if it.Status == queueStatusQueued && triggerReason == queueReasonExecutorUnavail && c.deferOfflineCron(next, views) {
		next.note(now, next.Status, "cron: executors unreachable, awaiting fresh probe")
		return true, c.commitLocked("cron awaiting fresh probe", next)
	}

	// Exhausted all fallback executors.
	next.FallbackHistory = append(next.FallbackHistory, skipped...)
	alert := formatFallbackExhaustedAlert(next, next.FallbackHistory)
	next.FallbackAlert = alert
	next = c.failedItem(next, alert)
	if tail != "" {
		next.Tail = finalReplyTail(tail)
	}
	if replyMsgID != "" {
		next.ReplyMessageID = replyMsgID
	}
	if err := c.finishLocked(next, alert); err != nil {
		return true, err
	}
	slog.Error("queue cron fallback exhausted",
		"item_id", next.ID,
		"alert", alert,
	)
	targets := c.reachableAlertTargetsLocked(next, views)
	mute := next.Visible != nil && next.Visible.Mute
	c.emitFallbackAlertLocked(next, alert, targets, mute)
	return true, nil
}

func (c *queueCenter) reachableAlertTargetsLocked(it *queueItem, views map[string]queueView) []queueSource {
	botNotInChat := make(map[string]bool)
	for _, ev := range it.FallbackHistory {
		if ev.Reason == queueReasonBotNotInChat {
			botNotInChat[queueTargetLabel(ev.From)+"\x00"+ev.From.SessionKey] = true
		}
	}
	var out []queueSource
	for _, cand := range it.fallbackCandidates() {
		key := queueTargetLabel(cand) + "\x00" + cand.SessionKey
		if botNotInChat[key] {
			continue
		}
		if view, ok := views[cand.Instance]; ok && view.Reachable {
			if row, hasSession := view.session(cand.Project, cand.SessionKey); hasSession && !row.Halted {
				out = append(out, cand)
			}
		}
	}
	return out
}

func (c *queueCenter) emitFallbackAlertLocked(it *queueItem, alert string, targets []queueSource, mute bool) {
	itemID := it.ID
	if c.stallNotifySession != "" && c.notify != nil {
		sessionKey := c.stallNotifySession
		c.spawn(func() { c.notify(sessionKey, alert) })
	}
	if mute || len(targets) == 0 || c.notifyFallback == nil {
		return
	}
	copied := append([]queueSource(nil), targets...)
	c.spawn(func() {
		for _, target := range copied {
			if err := c.notifyFallback(target, alert); err == nil {
				return
			} else {
				slog.Warn("queue fallback alert delivery failed", "item_id", itemID, "target", queueTargetLabel(target), "error", err)
			}
		}
	})
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func (s *APIServer) handleSessionNotice(w http.ResponseWriter, r *http.Request) {
	var req queueNoticeRequest
	if !decodeQueueJSON(w, r, &req) {
		return
	}
	if req.Project == "" || req.SessionKey == "" || strings.TrimSpace(req.Text) == "" {
		queueHTTPError(w, http.StatusBadRequest, errors.New("project, session_key and text are required"))
		return
	}
	if err := s.postSessionNotice(r.Context(), req.Project, req.SessionKey, req.Text); err != nil {
		queueHTTPError(w, http.StatusServiceUnavailable, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *APIServer) postSessionNotice(ctx context.Context, project, sessionKey, text string) error {
	s.mu.RLock()
	engine := s.engines[project]
	s.mu.RUnlock()
	if engine == nil {
		return errors.New("project not found")
	}
	return engine.sendRestartNotice(ctx, sessionKey, text)
}

func (p *queueRemote) postSessionNotice(ctx context.Context, target queueSource, text string) error {
	res, err := p.postJSON(ctx, "/x/sessions/notice", queueNoticeRequest{
		Project:    target.Project,
		SessionKey: target.SessionKey,
		Text:       text,
	})
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return fmt.Errorf("executor returned HTTP %d", res.StatusCode)
	}
	return nil
}

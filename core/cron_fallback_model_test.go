package core

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

const cronFallbackModelOnlineErr = `antigravity: invalid model selection (--model "gemini-4-neon-high" --effort ""): model gemini-4-neon-high is not recognized as a known model or custom model in settings`

const cronFallbackModelOnlineErrWithList = cronFallbackModelOnlineErr + "\nAvailable models:\n  Gemini 4 Hydrogen (High)\n  Gemini 4 Neon (High on 12-19)"

func cronFallbackModelRealLongErr() string {
	var b strings.Builder
	b.WriteString(cronFallbackModelOnlineErr)
	b.WriteString("\nAvailable models:")
	for i := 1; i <= 23; i++ {
		fmt.Fprintf(&b, "\n  Gemini 4 Candidate-%02d (High) [preview]", i)
	}
	return b.String()
}

func TestCronFallbackModelReasonClassification(t *testing.T) {
	cases := []struct {
		name       string
		reason     string
		detail     string
		wantReason string
		wantOK     bool
	}{
		{
			name:       "online_invalid_model_selection_full_list",
			reason:     "agent_error",
			detail:     cronFallbackModelOnlineErrWithList,
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "online_invalid_model_selection_plain",
			reason:     "agent_error",
			detail:     cronFallbackModelOnlineErr,
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "known_model_settings_phrase_only",
			reason:     "agent_error",
			detail:     "model foo is not recognized as a known model or custom model in settings",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "placeholder_model_not_found",
			reason:     "agent_error",
			detail:     "unknown model key MODEL_PLACEHOLDER_M532: model not found",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "cascade_timeout_prefixed_dot",
			reason:     "agent_error",
			detail:     "antigravity: timeout waiting for cascade to start running.",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "cascade_timeout_exact",
			reason:     "agent_error",
			detail:     "timeout waiting for cascade to start running",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "cascade_timeout_with_context_deadline_exceeded",
			reason:     "agent_error",
			detail:     "antigravity: timeout waiting for cascade to start running: context deadline exceeded",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "cascade_timeout_with_60s",
			reason:     "agent_error",
			detail:     "timeout waiting for cascade to start running (60s)",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "cascade_timeout_desc_prefix",
			reason:     "agent_error",
			detail:     "desc = timeout waiting for cascade to start running",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "cascade_timeout_multiline_stderr",
			reason:     "agent_error",
			detail:     "Error: timeout waiting for cascade to start running\n[bili] exited with code 1",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "canonical_model_unavailable",
			reason:     queueReasonModelUnavailable,
			detail:     "",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "canonical_model_unavailable_prefixed",
			reason:     queueReasonModelUnavailable + ": antigravity: invalid model selection",
			detail:     "",
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "legacy_executor_agent_error_with_online_detail",
			reason:     "agent_error",
			detail:     cronFallbackModelOnlineErr,
			wantReason: queueReasonModelUnavailable,
			wantOK:     true,
		},
		{
			name:       "negative_plain_agent_error",
			reason:     "agent_error",
			detail:     "something failed while running",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "negative_generic_invalid_model",
			reason:     "agent_error",
			detail:     "INVALID_ARGUMENT (code 400): invalid model",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "negative_unknown_custom_model_key",
			reason:     "agent_error",
			detail:     "unknown model key custom-model: model not found",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "negative_chinese_discussion_text",
			reason:     "agent_error",
			detail:     "讨论：模型不可用时只说 invalid model，不是本次错误",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "negative_empty",
			reason:     "",
			detail:     "",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "negative_agent_process_exited_body_mentions_invalid_model_selection",
			reason:     "agent_process_exited",
			detail:     "The log said invalid model selection in antigravity; here is the report",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "negative_agent_process_exited_body_mentions_cascade_timeout",
			reason:     "agent_process_exited",
			detail:     "Earlier we saw timeout waiting for cascade to start running and retried",
			wantReason: "",
			wantOK:     false,
		},
		{
			name:       "positive_agent_process_exited_empty_detail",
			reason:     "agent_process_exited",
			detail:     "",
			wantReason: queueReasonEmptyResponse,
			wantOK:     true,
		},
		{
			name:       "priority_bot_not_in_chat_reason",
			reason:     queueReasonBotNotInChat,
			detail:     cronFallbackModelOnlineErr,
			wantReason: queueReasonBotNotInChat,
			wantOK:     true,
		},
		{
			name:       "priority_quota_reason",
			reason:     queueReasonQuotaExceeded,
			detail:     cronFallbackModelOnlineErr,
			wantReason: queueReasonQuotaExceeded,
			wantOK:     true,
		},
		{
			name:       "priority_bot_not_in_chat_detail_beats_model_reason",
			reason:     queueReasonModelUnavailable,
			detail:     "feishu send failed: code=230002 msg=Bot/User can NOT be out of the chat",
			wantReason: queueReasonBotNotInChat,
			wantOK:     true,
		},
		{
			name:       "priority_quota_detail_beats_model_reason",
			reason:     queueReasonModelUnavailable,
			detail:     "API Error: 429 Individual quota reached",
			wantReason: queueReasonQuotaExceeded,
			wantOK:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotReason, gotOK := cronFallbackReason(tc.reason, tc.detail)
			if gotReason != tc.wantReason || gotOK != tc.wantOK {
				t.Fatalf("cronFallbackReason(%q, %q) = (%q, %v), want (%q, %v)",
					tc.reason, tc.detail, gotReason, gotOK, tc.wantReason, tc.wantOK)
			}
		})
	}
}

func TestCronFallbackModelSwitchesToBackupExecutor(t *testing.T) {
	cases := []struct {
		name       string
		reason     string
		tail       string
		wantReason string
	}{
		{
			name:       "legacy_executor_agent_error_with_online_tail",
			reason:     "agent_error",
			tail:       cronFallbackModelOnlineErr,
			wantReason: queueReasonModelUnavailable,
		},
		{
			name:       "new_executor_model_unavailable_reason",
			reason:     queueReasonModelUnavailable,
			tail:       cronFallbackModelOnlineErr,
			wantReason: queueReasonModelUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newFBEnv(t)
			res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
			if err != nil || code != http.StatusCreated {
				t.Fatalf("enqueue: HTTP %d err=%v", code, err)
			}
			e.c.step(context.Background())
			if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
				t.Fatalf("initial dispatch = %v, want [ser7]", got)
			}

			e.finish(res.ID, queueReportFailed, tc.reason, tc.tail)

			it := e.c.lookup(res.ID)
			if it.Status != queueStatusQueued || it.FallbackIndex != 1 {
				t.Fatalf("after model failure: status=%s fallbackIndex=%d, want queued/1", it.Status, it.FallbackIndex)
			}
			if len(it.FallbackHistory) != 1 || it.FallbackHistory[0].Reason != tc.wantReason {
				t.Fatalf("fallback history = %+v, want one entry with reason %q", it.FallbackHistory, tc.wantReason)
			}
			if !strings.Contains(it.FallbackAlert, tc.wantReason) || len(e.alerts) != 1 || !strings.Contains(e.alerts[0].text, tc.wantReason) {
				t.Fatalf("expected visible alert mentioning %q: item alert=%q alerts=%+v", tc.wantReason, it.FallbackAlert, e.alerts)
			}
			if len(e.notes) != 1 || !strings.Contains(e.notes[0], tc.wantReason) {
				t.Fatalf("expected ops note mentioning %q, got %+v", tc.wantReason, e.notes)
			}

			e.c.step(context.Background())
			if got := e.sentInstances(); len(got) != 2 || got[0] != "ser7" || got[1] != "n239" {
				t.Fatalf("dispatch sequence = %v, want [ser7 n239]", got)
			}
			e.finish(res.ID, queueReportDone, "", "backup completed scan")

			it = e.c.lookup(res.ID)
			if it.Status != queueStatusDone || it.Instance != "n239" || it.FallbackIndex != 1 {
				t.Fatalf("unexpected final item: status=%s inst=%s idx=%d", it.Status, it.Instance, it.FallbackIndex)
			}
		})
	}
}

func TestCronFallbackModelExhaustedAndHalted(t *testing.T) {
	t.Run("exhausted_when_backup_also_model_unavailable", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())
		e.finish(res.ID, queueReportFailed, "agent_error", cronFallbackModelOnlineErr)
		e.c.step(context.Background())
		e.finish(res.ID, queueReportFailed, queueReasonModelUnavailable, cronFallbackModelOnlineErr)

		it := e.c.lookup(res.ID)
		if it.Executor != nil || !strings.Contains(it.LastError, "定时任务全链路失败") || !strings.Contains(it.FallbackAlert, "定时任务全链路失败") {
			t.Fatalf("expected visible full-chain failure: exec=%+v err=%q alert=%q", it.Executor, it.LastError, it.FallbackAlert)
		}
		if len(it.FallbackHistory) != 2 ||
			it.FallbackHistory[0].Reason != queueReasonModelUnavailable ||
			it.FallbackHistory[1].Reason != queueReasonModelUnavailable {
			t.Fatalf("expected 2 model_unavailable fallback history entries, got %+v", it.FallbackHistory)
		}
		if len(e.notes) != 2 || !strings.Contains(e.notes[1], "定时任务全链路失败") {
			t.Fatalf("expected exhausted alert on ops session, got %+v", e.notes)
		}
		if len(e.alerts) != 2 || !strings.Contains(e.alerts[1].text, "定时任务全链路失败") {
			t.Fatalf("expected exhausted alert on chat target, got %+v", e.alerts)
		}
	})

	t.Run("halted_group_blocks_fallback_switch", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())
		if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
			t.Fatalf("initial dispatch = %v, want [ser7]", got)
		}
		e.mu.Lock()
		e.halted["feishu:oc_bugscan:ou_main"] = true
		e.mu.Unlock()

		e.finish(res.ID, queueReportFailed, "agent_error", cronFallbackModelOnlineErr)
		e.c.step(context.Background())

		if got := e.sentInstances(); len(got) != 1 {
			t.Fatalf("halted group must never switch to backup: dispatched=%v", got)
		}
		it := e.c.lookup(res.ID)
		if it.Executor != nil || !strings.Contains(it.FallbackAlert, "fallback aborted: group is stopped") {
			t.Fatalf("expected halted abort without dispatch: exec=%+v alert=%q err=%q", it.Executor, it.FallbackAlert, it.LastError)
		}
		if len(it.FallbackHistory) != 1 || it.FallbackHistory[0].Reason != queueReasonModelUnavailable {
			t.Fatalf("expected recorded model_unavailable trigger before halt abort, got %+v", it.FallbackHistory)
		}
		if len(e.alerts) != 0 || len(e.notes) != 0 {
			t.Fatalf("halted abort must not emit fallback alerts: alerts=%+v notes=%+v", e.alerts, e.notes)
		}
	})

	t.Run("halt_check_error_is_fail_closed", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())
		e.c.halt = func(string) (bool, error) { return false, errors.New("halt marker unreadable") }

		e.finish(res.ID, queueReportFailed, "agent_error", cronFallbackModelOnlineErr)
		e.c.step(context.Background())

		if got := e.sentInstances(); len(got) != 1 {
			t.Fatalf("halt check error must never switch to backup: dispatched=%v", got)
		}
		it := e.c.lookup(res.ID)
		if it.Executor != nil || !strings.Contains(it.FallbackAlert, "fallback aborted: cannot check group stop marker") {
			t.Fatalf("expected fail-closed halt error abort: exec=%+v alert=%q err=%q", it.Executor, it.FallbackAlert, it.LastError)
		}
	})
}

func TestCronFallbackModelCompactDetail(t *testing.T) {
	longSingleLine := cronFallbackModelOnlineErr + ": " + strings.Repeat("detail-padding ", 40)
	beforeLogs := strings.Repeat("worker: ordinary log line before failure\n", 12)
	afterLogs := strings.Repeat("worker: ordinary log line after failure\n", 12)
	placeholderLine := "unknown model key MODEL_PLACEHOLDER_M532: model not found"
	tailTimeout := strings.Repeat("worker: ordinary log line before timeout\n", 12) +
		"antigravity: timeout waiting for cascade to start running (60s)"

	cases := []struct {
		name         string
		errText      string
		wantContains string
		wantLenGT    int
	}{
		{
			name:         "real_23_line_available_models_error",
			errText:      cronFallbackModelRealLongErr(),
			wantContains: "invalid model selection",
			wantLenGT:    finalReplyTailRunes,
		},
		{
			name:         "single_long_invalid_model_selection_line",
			errText:      longSingleLine,
			wantContains: "invalid model selection",
			wantLenGT:    finalReplyTailRunes,
		},
		{
			name:         "middle_placeholder_line_with_long_logs_before_and_after",
			errText:      beforeLogs + placeholderLine + "\n" + afterLogs,
			wantContains: "unknown model key MODEL_PLACEHOLDER_M532: model not found",
			wantLenGT:    finalReplyTailRunes,
		},
		{
			name:         "long_log_tail_cascade_timeout",
			errText:      tailTimeout,
			wantContains: "timeout waiting for cascade to start running",
			wantLenGT:    finalReplyTailRunes,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := len([]rune(tc.errText)); got <= tc.wantLenGT {
				t.Fatalf("test fixture too short: %d runes, want > %d", got, tc.wantLenGT)
			}
			compact := compactModelUnavailableDetail(tc.errText)
			if !strings.Contains(compact, tc.wantContains) {
				t.Fatalf("compactModelUnavailableDetail lost key error %q: %q", tc.wantContains, compact)
			}
			if !isModelUnavailableText(compact) {
				t.Fatalf("compactModelUnavailableDetail output not classified as model_unavailable: %q", compact)
			}
			tail := finalReplyTail(compact)
			if !strings.Contains(tail, tc.wantContains) || !isModelUnavailableText(tail) {
				t.Fatalf("finalReplyTail(compact) lost key error %q: %q", tc.wantContains, tail)
			}
		})
	}

	t.Run("short_single_line_preserved_verbatim", func(t *testing.T) {
		if got := compactModelUnavailableDetail(cronFallbackModelOnlineErr); got != cronFallbackModelOnlineErr {
			t.Fatalf("short error changed: %q", got)
		}
	})

	t.Run("unicode_expansion_does_not_panic_or_corrupt", func(t *testing.T) {
		raw := strings.Repeat("Ⱥ", 20) + " invalid model selection\nAvailable models:\n  m1"
		compact := compactModelUnavailableDetail(raw)
		if !utf8.ValidString(compact) {
			t.Fatalf("compact output is not valid UTF-8: %q", compact)
		}
		if strings.Contains(compact, "Available models") || !strings.Contains(compact, "invalid model selection") {
			t.Fatalf("unexpected compact output: %q", compact)
		}
	})

	t.Run("unicode_shrink_preserves_trailing_chinese", func(t *testing.T) {
		raw := "antigravity: invalid model selection (--model \"İ\") " + strings.Repeat("İ", 10) +
			"末尾中文\nAvailable models:\n  m1"
		compact := compactModelUnavailableDetail(raw)
		if !utf8.ValidString(compact) {
			t.Fatalf("compact output is not valid UTF-8: %q", compact)
		}
		if strings.Contains(compact, "Available models") || !strings.Contains(compact, "末尾中文") {
			t.Fatalf("compact output lost trailing text or kept model list: %q", compact)
		}
	})

	t.Run("single_long_line_middle_needle_survives_tail", func(t *testing.T) {
		raw := strings.Repeat("a", 310) + "invalid model selection: bad model" + strings.Repeat("b", 310)
		compact := compactModelUnavailableDetail(raw)
		if !utf8.ValidString(compact) {
			t.Fatalf("compact output is not valid UTF-8: %q", compact)
		}
		tail := finalReplyTail(compact)
		if !utf8.ValidString(tail) || !isModelUnavailableText(tail) {
			t.Fatalf("finalReplyTail(compact) lost middle needle: %q", tail)
		}
	})

	t.Run("cross_line_placeholder_and_model_not_found", func(t *testing.T) {
		raw := strings.Repeat("preamble log line\n", 25) +
			"unknown model key MODEL_PLACEHOLDER_M532\ndetail: model not found\n" +
			strings.Repeat("trailing log line\n", 25)
		compact := compactModelUnavailableDetail(raw)
		tail := finalReplyTail(compact)
		if !utf8.ValidString(compact) || !utf8.ValidString(tail) || !isModelUnavailableText(tail) {
			t.Fatalf("finalReplyTail(compact) lost cross-line placeholder error: %q", tail)
		}
	})

	t.Run("needle_near_line_end_clamps_window", func(t *testing.T) {
		raw := strings.Repeat("header log line\n", 20) + strings.Repeat("z", 400) + " invalid model selection\n" +
			strings.Repeat("trailing log line\n", 20)
		compact := compactModelUnavailableDetail(raw)
		tail := finalReplyTail(compact)
		if !utf8.ValidString(compact) || !utf8.ValidString(tail) || !isModelUnavailableText(tail) {
			t.Fatalf("finalReplyTail(compact) lost end-of-line needle: %q", tail)
		}
	})
}

func TestCronFallbackModelAgentProcessExitedCenter(t *testing.T) {
	t.Run("empty_agent_process_exited_switches_to_backup", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())
		e.finish(res.ID, queueReportFailed, "agent_process_exited", "")
		it := e.c.lookup(res.ID)
		if it.Status != queueStatusQueued || it.FallbackIndex != 1 {
			t.Fatalf("after empty agent_process_exited: status=%s idx=%d, want queued/1", it.Status, it.FallbackIndex)
		}
		if len(it.FallbackHistory) != 1 || it.FallbackHistory[0].Reason != queueReasonEmptyResponse {
			t.Fatalf("fallback history = %+v, want one empty_response entry", it.FallbackHistory)
		}
		e.c.step(context.Background())
		if got := e.sentInstances(); len(got) != 2 || got[0] != "ser7" || got[1] != "n239" {
			t.Fatalf("dispatch sequence = %v, want [ser7 n239]", got)
		}
	})

	t.Run("nonempty_assistant_body_never_switches", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())
		e.finish(res.ID, queueReportFailed, "agent_process_exited", "排查确认昨日告警系 invalid model selection 所致")
		e.c.step(context.Background())
		if got := e.sentInstances(); len(got) != 1 {
			t.Fatalf("non-empty exit body must never switch to backup: dispatched=%v", got)
		}
		it := e.c.lookup(res.ID)
		if it.Executor != nil || it.LastError != "agent_process_exited" {
			t.Fatalf("unexpected failed item: exec=%+v lastError=%q", it.Executor, it.LastError)
		}
		if it.FallbackAlert != "" || len(it.FallbackHistory) != 0 || len(e.alerts) != 0 || len(e.notes) != 0 {
			t.Fatalf("non-empty exit body must not emit fallback alerts: alert=%q history=%+v alerts=%+v notes=%+v",
				it.FallbackAlert, it.FallbackHistory, e.alerts, e.notes)
		}
	})
}

func TestCronFallbackModelNonCronItemDoesNotSwitch(t *testing.T) {
	e := newFBEnv(t)
	req := cronFallbackReq("task:manual-1")
	req.Line = "adhoc"
	req.FallbackExecutors = nil
	res, code, err := e.c.enqueue(req)
	if err != nil || code != http.StatusCreated {
		t.Fatalf("enqueue: HTTP %d err=%v", code, err)
	}
	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
		t.Fatalf("initial dispatch = %v, want [ser7]", got)
	}
	e.finish(res.ID, queueReportFailed, queueReasonModelUnavailable, cronFallbackModelOnlineErr)
	e.c.step(context.Background())

	if got := e.sentInstances(); len(got) != 1 {
		t.Fatalf("non-fallback item must not be redispatched: dispatched=%v", got)
	}
	it := e.c.lookup(res.ID)
	if it.Executor != nil || it.LastError != queueReasonModelUnavailable {
		t.Fatalf("unexpected non-fallback failure state: exec=%+v lastError=%q", it.Executor, it.LastError)
	}
	if it.FallbackAlert != "" || len(it.FallbackHistory) != 0 || len(e.alerts) != 0 || len(e.notes) != 0 {
		t.Fatalf("non-fallback item must not emit fallback alerts: alert=%q history=%+v alerts=%+v notes=%+v",
			it.FallbackAlert, it.FallbackHistory, e.alerts, e.notes)
	}
}

func TestCronFallbackModelEngineEventErrorClassification(t *testing.T) {
	realLongErr := cronFallbackModelRealLongErr()
	cases := []struct {
		name             string
		errMsg           string
		wantReason       string
		wantTailExact    bool
		wantTailContains string
		wantTailAbsent   string
		wantSentContains string
	}{
		{
			name:          "invalid_model_selection_short_maps_to_model_unavailable",
			errMsg:        cronFallbackModelOnlineErr,
			wantReason:    queueReasonModelUnavailable,
			wantTailExact: true,
		},
		{
			name:             "real_long_available_models_error_keeps_first_line",
			errMsg:           realLongErr,
			wantReason:       queueReasonModelUnavailable,
			wantTailContains: "invalid model selection",
			wantTailAbsent:   "Available models",
			wantSentContains: "Available models:",
		},
		{
			name:          "quota_beats_model_unavailable",
			errMsg:        "API Error: 429 Individual quota reached: " + cronFallbackModelOnlineErr,
			wantReason:    queueReasonQuotaExceeded,
			wantTailExact: true,
		},
		{
			name:          "bot_not_in_chat_beats_model_unavailable",
			errMsg:        "feishu send failed: code=230002 msg=Bot/User can NOT be out of the chat: " + cronFallbackModelOnlineErr,
			wantReason:    queueReasonBotNotInChat,
			wantTailExact: true,
		},
		{
			name:          "ordinary_error_stays_agent_error",
			errMsg:        "agent exploded unexpectedly",
			wantReason:    "agent_error",
			wantTailExact: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
			tfNext(t, a, "MAIN").s.finish("main ready")
			qxIdle(t, e, key)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			reports := make(chan qxReport, 2)
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx,
				func(_ context.Context, item, event string, body queueTurnReport) error {
					reports <- qxReport{item, event, body}
					return nil
				})
			x.halt = func(string) (bool, error) { return false, nil }
			req := queueTurnRequest{ItemID: "q_model_err", Project: "test", SessionKey: key, Prompt: "queued request"}
			start, status, err := x.accept(req)
			if status != http.StatusAccepted || err != nil {
				t.Fatalf("accept: HTTP %d %v", status, err)
			}
			session := tfNext(t, a, req.Prompt).s
			session.events <- Event{Type: EventError, Error: errors.New(tc.errMsg)}

			for _, event := range []string{"started", "finished"} {
				select {
				case report := <-reports:
					if report.event != event || report.item != req.ItemID || report.body.TurnID != start.TurnID {
						t.Fatalf("wrong report for %s: %+v", event, report)
					}
					if event == "finished" {
						if report.body.Status != queueReportFailed || report.body.Reason != tc.wantReason {
							t.Fatalf("finished report status=%q reason=%q, want failed/%q", report.body.Status, report.body.Reason, tc.wantReason)
						}
						if tc.wantTailExact && report.body.Tail != tc.errMsg {
							t.Fatalf("finished report tail=%q, want original error %q", report.body.Tail, tc.errMsg)
						}
						if tc.wantTailContains != "" && !strings.Contains(report.body.Tail, tc.wantTailContains) {
							t.Fatalf("finished report tail=%q, want contains %q", report.body.Tail, tc.wantTailContains)
						}
						if tc.wantTailAbsent != "" && strings.Contains(report.body.Tail, tc.wantTailAbsent) {
							t.Fatalf("finished report tail=%q, want absent %q", report.body.Tail, tc.wantTailAbsent)
						}
						if len([]rune(report.body.Tail)) > finalReplyTailRunes {
							t.Fatalf("finished report tail length %d exceeds %d", len([]rune(report.body.Tail)), finalReplyTailRunes)
						}
					}
				case <-ctx.Done():
					t.Fatalf("no queue %s report: %v", event, ctx.Err())
				}
			}
			qxIdle(t, e, key)
			if tc.wantSentContains != "" {
				tfWait(t, func() bool {
					for _, s := range p.getSent() {
						if strings.Contains(s, tc.wantSentContains) {
							return true
						}
					}
					return false
				})
			}
			tfWait(t, func() bool { x.mu.Lock(); defer x.mu.Unlock(); return len(x.items) == 0 })
		})
	}
}

package core

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestCronPolicySchedule(t *testing.T) {
	p := DefaultCronPolicy()
	if !p.Enforce || p.MinIntervalMins != 120 || !p.RequireNewPerRun {
		t.Fatalf("unsafe defaults: %+v", p)
	}
	for _, tc := range []struct {
		expr string
		deny bool
	}{
		{"@every 119m59s", true},
		{"@every 2h", false},
		{"@hourly", true},
		{"@weekly", false},
		{"TZ=UTC 0 */2 * * *", false},
		{"CRON_TZ=Europe/London 0 */2 * * *", true},
		{"0 0,6,7 * * *", true},
		{"0 0,23 * * *", true},
		{"0 0,23 * * MON,SAT,SUN", true},
		{"0 0,23 * * MON,WED", false},
		{"0 0,23 1,30,31 * *", true},
		{"0 0,23 1,31 1,12 *", true},
		{"0 0,23 1,29 2 *", false},
		{"0 0,23 1,28 2,3 *", true}, // Feb 28 and Mar 1 are adjacent only in common years
		{"0 0,23 28 2 MON", true},   // first overnight collision on Feb 27/28, 2034
		{"TZ=Asia/Shanghai 0 0,23 28 2 MON", true},
		{"TZ=America/New_York 0 1,3 14,15 3 *", true}, // first short gap on March 14, 2027
		{"TZ=America/New_York 0 1,3 * * *", true},     // one hour apart at spring-forward
		{"0 1,9,10 13 * *", true},
		{"0 0,12 29 FEB *", false},
		{"0 0 31 12 *", false},
		{"*/5 * 1 12 *", false},
		{"TZ=UTC */5 * 01 12 ?", false},
		{"CRON_TZ=UTC */5 * 1 12 FRI", true},
		{"*/5 * 1 12 */2", true},
		{"*/5 * 1,2 12 *", true},
		{"*/5 * 1 10-12 *", true},
		{"*/5 * 1 DEC *", true},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			job := &CronJob{CronExpr: tc.expr, SessionMode: "new-per-run"}
			err := p.Validate(job, false)
			if (err != nil) != tc.deny || err != nil && !strings.Contains(err.Error(), "min_interval_mins=120") {
				t.Fatalf("deny=%t, got %v", tc.deny, err)
			}
			if job.SessionMode != "new-per-run" {
				t.Fatal("validation mutated job")
			}
		})
	}
}

func TestCronPolicyGuidance(t *testing.T) {
	p := DefaultCronPolicy()
	for _, mode := range []string{"", "new_per_run"} {
		err := p.Validate(&CronJob{CronExpr: "@hourly", SessionMode: mode}, false)
		for _, hint := range []string{">=120m", "--session-mode new_per_run", "month", "day", "timer", "allowlist", "--override-policy"} {
			if err == nil || !strings.Contains(err.Error(), hint) {
				t.Errorf("missing %q in rejection: %v", hint, err)
			}
		}
	}
}

func TestCronPolicyExemptions(t *testing.T) {
	p := DefaultCronPolicy()
	p.AllowlistIDs = []string{"", " ", "job-12"}
	p.AllowlistDescTokens = []string{"", " ", "[ops]"}
	for _, tc := range []struct {
		id, desc string
		allow    bool
	}{
		{"job-12", "", true},
		{"job-123", "poll [ops] now", true},
		{"job-1", "poll [OPS] now", false},
		{"job-123", "", false},
		{"", "poll now", false},
		{" ", " ", false},
	} {
		err := p.Validate(&CronJob{ID: tc.id, Description: tc.desc, CronExpr: "@hourly"}, false)
		if (err == nil) != tc.allow {
			t.Errorf("id=%q desc=%q allow=%t, got %v", tc.id, tc.desc, tc.allow, err)
		}
	}
	for _, mode := range []string{"", " ", "reuse"} {
		if err := p.Validate(&CronJob{CronExpr: "*/5 * 1 12 *", SessionMode: mode}, false); err == nil ||
			!strings.Contains(err.Error(), "session_mode=new_per_run") {
			t.Errorf("date exemption must still check session_mode=%q: %v", mode, err)
		}
	}
	p.RequireNewPerRun = false
	p.MinIntervalMins = 60
	if err := p.Validate(&CronJob{CronExpr: "@hourly"}, false); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(&CronJob{CronExpr: "@every 59m"}, false); err == nil {
		t.Fatal("disabled session rule bypassed interval check")
	}
	p.Enforce = false
	if err := p.Validate(&CronJob{CronExpr: "@every 1m"}, false); err != nil {
		t.Fatal(err)
	}
}

func TestCronPolicyAlwaysRejectsInvalidInput(t *testing.T) {
	p := DefaultCronPolicy()
	p.AllowlistDescTokens = []string{"exempt"}
	for _, job := range []*CronJob{
		nil,
		{CronExpr: ""},
		{CronExpr: "bad expression"},
		{CronExpr: "CRON_TZ=UTC"},
		{CronExpr: "TZ="},
		{CronExpr: ", * * * *"},
		{CronExpr: "0 0 31 2 *"},
		{CronExpr: "@daily", SessionMode: "invalid"},
		{CronExpr: "@daily", Mode: "invalid"},
	} {
		if job != nil {
			job.Description = "exempt"
		}
		if p.Validate(job, true) == nil || p.Validate(job, false) == nil || (CronPolicy{}).Validate(job, false) == nil {
			t.Errorf("invalid job passed validation: %+v", job)
		}
	}
}

func TestCronPolicyOverrideAuditedOnceAndNotPersisted(t *testing.T) {
	buf, restore := captureSlog(t)
	defer restore()
	p := DefaultCronPolicy()
	job := &CronJob{ID: "job-12", CronExpr: "@hourly", Prompt: "private-prompt", Description: "private-desc"}
	if err := p.Validate(job, true); err != nil {
		t.Fatal(err)
	}
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil || entry["level"] != "WARN" ||
		entry["id"] != job.ID || !strings.Contains(buf.String(), "override") || strings.Contains(buf.String(), "private") {
		t.Fatalf("unexpected override audit: %s", buf)
	}
	if p.Validate(job, false) == nil {
		t.Fatal("override escaped original validation")
	}
}

func TestCronAgentExamplesAndLocalizedGuidance(t *testing.T) {
	count := 0
	p := DefaultCronPolicy()
	for _, line := range strings.Split(AgentSystemPrompt(), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "cc-connect cron add ") || strings.Contains(line, "<min>") {
			continue
		}
		_, args, ok := strings.Cut(line, "--cron \"")
		expr, _, quoted := strings.Cut(args, "\"")
		if !ok || !quoted || !strings.Contains(line, "--session-mode new_per_run") || p.Validate(&CronJob{CronExpr: expr, SessionMode: "new_per_run"}, false) != nil {
			t.Fatalf("invalid example: %s", line)
		}
		count++
	}
	if count < 3 {
		t.Fatalf("expected three runnable examples, got %d", count)
	}
	err := p.Validate(&CronJob{CronExpr: "@hourly"}, false)
	seen := map[string]bool{}
	for _, lang := range []Language{LangEnglish, LangChinese, LangTraditionalChinese, LangJapanese, LangSpanish} {
		msg := NewI18n(lang).cronError(err)
		if seen[msg] || !strings.Contains(msg, "120") || !strings.Contains(msg, "new_per_run") || strings.Contains(msg, "--override-policy") {
			t.Fatalf("wrong guidance for %v: %s", lang, msg)
		}
		seen[msg] = true
	}
}

func TestCronPolicyDaemonClock(t *testing.T) {
	api, _ := cronPolicyHandlers(t)
	w := scheduledRequest(t, api.mux, http.MethodGet, "/cron/policy?time_zone=Invalid", nil)
	var snapshot CronPolicySnapshot
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &snapshot) != nil || snapshot.TimeZone != time.Local.String() {
		t.Fatalf("wrong scheduler clock: %d %s", w.Code, w.Body)
	}
	body := scheduledAddBody("self", scheduledSelfKey)
	body["cron_expr"], body["session_mode"] = "0 */2 * * *", "new_per_run"
	want := http.StatusOK
	body["time_zone"] = "Europe/London"
	if DefaultCronPolicy().Validate(&CronJob{CronExpr: "0 */2 * * *", SessionMode: "new_per_run"}, false) != nil {
		want = http.StatusBadRequest
		body["time_zone"] = "UTC"
	}
	w = scheduledRequest(t, api.mux, http.MethodPost, "/cron/add", body)
	if w.Code != want {
		t.Fatalf("client affected scheduler clock: %d %s, want %d", w.Code, w.Body, want)
	}
}

package core

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// CronPolicy is shared by the scheduler and CLI. Exceptions are evaluated
// against the candidate job. An explicit override applies to one write only.
type CronPolicy struct {
	Enforce             bool     `json:"enforce"`
	MinIntervalMins     int      `json:"min_interval_mins"`
	RequireNewPerRun    bool     `json:"require_new_per_run"`
	AllowlistIDs        []string `json:"allowlist_ids"`
	AllowlistDescTokens []string `json:"allowlist_desc_tokens"`

	// The CLI resolves the scheduler's clock from the read-only policy
	// response. Daemon validation always defaults to its own local clock.
	Location *time.Location `json:"-" toml:"-"`
}

func DefaultCronPolicy() CronPolicy {
	return CronPolicy{Enforce: true, MinIntervalMins: 120, RequireNewPerRun: true}
}

// Validate checks scheduling and mode rules without mutating the job.
// Project, session key and queue validation belong to their respective owners.
func (p CronPolicy) Validate(job *CronJob, override bool) error {
	if job == nil {
		return fmt.Errorf("cron job is required")
	}
	if err := validateCronModes(job); err != nil {
		return err
	}
	schedule, err := parseCronScheduleIn(job.CronExpr, p.Location)
	if err != nil {
		return err
	}
	if override {
		slog.Warn("cron: policy override", "phase", "validation", "id", job.ID, "project", job.Project,
			"cron_expr", job.CronExpr, "session_mode", job.SessionMode)
		return nil
	}
	if !p.Enforce {
		return nil
	}
	if p.allowlisted(job) {
		slog.Warn("cron: policy allowlist matched", "phase", "validation", "id", job.ID, "project", job.Project)
		return nil
	}
	if p.RequireNewPerRun && !job.UsesNewSessionPerRun() {
		return p.rejection("explicit session_mode=new_per_run required")
	}
	limited, mixedDays := cronDateRules(job.CronExpr)
	if limited {
		return nil
	}
	return p.checkInterval(schedule, mixedDays)
}

func (p CronPolicy) rejection(reason string) error {
	mode := ""
	if p.RequireNewPerRun {
		mode = " and --session-mode new_per_run"
	}
	return &cronPolicyError{minMins: p.MinIntervalMins, requireNew: p.RequireNewPerRun, detail: fmt.Sprintf("cron policy: %s. Use an interval >=%dm%s. A numeric day and month with weekday * or ? waive only the interval. For one run use timer. For exceptions use the allowlist or --override-policy",
		reason, p.MinIntervalMins, mode)}
}

type cronPolicyError struct {
	detail     string
	minMins    int
	requireNew bool
}

func (e *cronPolicyError) Error() string { return e.detail }

var (
	errInvalidCronExpr        = errors.New("invalid cron expression")
	errInvalidCronSessionMode = errors.New("invalid session_mode")
	errInvalidCronMode        = errors.New("invalid mode")
)

// Chat commands don't expose the CLI override switch.
func (i *I18n) cronError(err error) string {
	if violation, ok := err.(*cronPolicyError); ok {
		text := i.Tf(MsgCronPolicyInterval, violation.minMins)
		if violation.requireNew {
			text += " " + i.T(MsgCronPolicySession)
		}
		return text
	}
	switch {
	case errors.Is(err, errInvalidCronSessionMode):
		return i.T(MsgCronInvalidSessionMode)
	case errors.Is(err, errInvalidCronMode):
		return i.T(MsgCronInvalidMode)
	case errors.Is(err, errInvalidCronExpr):
		return i.T(MsgCronInvalidExpr)
	default:
		// Store errors can include server paths. Keep details in the log.
		slog.Warn("cron: chat command failed", "error", err)
		return i.T(MsgCronStorageError)
	}
}

func (i *I18n) cronJobError(id string, err error) string {
	switch {
	case errors.Is(err, ErrCronJobNotFound):
		return i.Tf(MsgCronNotFound, id)
	case errors.Is(err, ErrCronProjectNotFound):
		return i.T(MsgCronProjectUnavailable)
	case errors.Is(err, errCronShellRequiresAdmin):
		return i.Tf(MsgAdminRequired, "/cron exec")
	default:
		return i.cronError(err)
	}
}

func validateCronModes(j *CronJob) error {
	mode := NormalizeCronSessionMode(j.SessionMode)
	if mode != "" && mode != "new_per_run" {
		return fmt.Errorf("%w %q (want reuse, new_per_run, or new-per-run)", errInvalidCronSessionMode, j.SessionMode)
	}
	switch j.Mode {
	case "", "default", "bypassPermissions", "acceptEdits", "plan", "auto", "dontAsk":
		return nil
	default:
		return fmt.Errorf("%w %q (want default, bypassPermissions, acceptEdits, plan, auto, or dontAsk)", errInvalidCronMode, j.Mode)
	}
}

func (p CronPolicy) allowlisted(job *CronJob) bool {
	for _, id := range p.AllowlistIDs {
		if id == job.ID && strings.TrimSpace(id) != "" {
			return true
		}
	}
	for _, token := range p.AllowlistDescTokens {
		if strings.TrimSpace(token) != "" && strings.Contains(job.Description, token) {
			return true
		}
	}
	return false
}

// Start just before a leap year, including the first tick at midnight.
// Match the executing clock (robfig uses time.Local unless TZ is explicit).
func cronPolicyEpoch(schedule cron.Schedule) time.Time {
	loc := time.Local
	if spec, ok := schedule.(*cron.SpecSchedule); ok && spec.Location != time.Local {
		loc = spec.Location
	}
	return time.Date(2024, time.January, 1, 0, 0, -1, 0, loc)
}

func parseCronScheduleIn(expr string, loc *time.Location) (cron.Schedule, error) {
	// robfig/cron v3.0.1 slices at the first space after TZ= without
	// checking for -1. Reject a missing zone or schedule before calling it.
	if strings.HasPrefix(expr, "TZ=") || strings.HasPrefix(expr, "CRON_TZ=") {
		if zone, _, ok := strings.Cut(expr, " "); !ok || strings.HasSuffix(zone, "=") {
			return nil, fmt.Errorf("%w %q: expected timezone and schedule", errInvalidCronExpr, expr)
		}
	}
	s, err := cron.ParseStandard(expr)
	if err != nil {
		return nil, fmt.Errorf("%w %q: %w", errInvalidCronExpr, expr, err)
	}
	// A comma-only field parses as an empty bitmap. Avoid an expensive
	// Next search and reject impossible dates even for exempt jobs.
	if spec, ok := s.(*cron.SpecSchedule); ok &&
		(spec.Minute == 0 || spec.Hour == 0 || spec.Dom == 0 || spec.Month == 0 || spec.Dow == 0) {
		return nil, fmt.Errorf("%w %q: empty field", errInvalidCronExpr, expr)
	}
	// robfig uses time.Local as a sentinel for the scheduler location.
	// Keep any explicit TZ or CRON_TZ and never change global time.Local.
	if spec, ok := s.(*cron.SpecSchedule); ok && spec.Location == time.Local && loc != nil {
		spec.Location = loc
	}
	if s.Next(cronPolicyEpoch(s)).IsZero() {
		return nil, fmt.Errorf("%w %q: no matching date", errInvalidCronExpr, expr)
	}
	return s, nil
}

// A restricted weekday is ORed with a restricted day of month by cron.
// Only literal numeric dates with unrestricted weekdays qualify.
func cronDateRules(expr string) (limited, mixedDays bool) {
	fields := strings.Fields(expr)
	if len(fields) == 6 {
		fields = fields[1:] // optional TZ or CRON_TZ prefix, already parsed
	}
	if len(fields) != 5 {
		return false, false
	}
	if fields[4] != "*" && fields[4] != "?" {
		return false, fields[2] != "*" && fields[2] != "?"
	}
	_, dayErr := strconv.ParseUint(fields[2], 10, 8)
	_, monthErr := strconv.ParseUint(fields[3], 10, 8)
	return dayErr == nil && monthErr == nil, false
}

// Check consecutive activations, including midnight and year boundaries.
// Checking only the first pair misses mixed steps, lists and sparse schedules.
func (p CronPolicy) checkInterval(schedule cron.Schedule, mixedDays bool) error {
	first := schedule.Next(cronPolicyEpoch(schedule))
	// Include both leap and common years: February 28 to March 1
	// is shorter in 2025 than it is in the reference year.
	stop := first.AddDate(2, 0, 1)
	_, zoneEnd := first.ZoneBounds()
	if mixedDays || !zoneEnd.IsZero() {
		// Weekday collisions and DST on restricted dates can take years. 2024–2051
		// covers all weekday and leap-year combinations.
		stop = first.AddDate(28, 0, 1)
	}
	_, calendar := schedule.(*cron.SpecSchedule)
	daySpan := time.Duration(-1)
	for prev := first; prev.Before(stop); {
		next := schedule.Next(prev)
		if !next.After(prev) {
			return fmt.Errorf("%w: no next activation", errInvalidCronExpr)
		}
		if gap := next.Sub(prev); int(gap/time.Minute) < p.MinIntervalMins {
			return p.rejection(fmt.Sprintf("interval %s is below min_interval_mins=%d", gap, p.MinIntervalMins))
		}
		if !calendar || p.MinIntervalMins <= 1 { // @every is constant, five-field cron is minute-granular
			break
		}
		// In a fixed zone every matching date has identical intraday
		// ticks. After the first day only compare overnight gaps.
		if zoneEnd.IsZero() && (next.Year() != prev.Year() || next.YearDay() != prev.YearDay()) {
			if daySpan < 0 {
				daySpan = prev.Sub(first)
				if int((24*time.Hour-daySpan)/time.Minute) >= p.MinIntervalMins {
					break
				}
			}
			next = next.Add(daySpan)
		}
		prev = next
	}
	return nil
}

// CronEditNeedsPolicy leaves cleanup of pre-policy jobs available.
func CronEditNeedsPolicy(field string, value any) bool {
	return field == "cron_expr" || field == "session_mode" || (field == "enabled" && value == true)
}

// ValidateEdit applies the same field conversion and policy as the daemon.
// Only policy-sensitive CLI edits need a snapshot of the existing job.
func (p CronPolicy) ValidateEdit(job *CronJob, field string, value any, override bool) error {
	if !CronEditNeedsPolicy(field, value) {
		return updateJobField(&CronJob{}, field, value)
	}
	if job == nil {
		return fmt.Errorf("cron edit requires the current job")
	}
	next := job.clone()
	if err := updateJobField(next, field, value); err != nil {
		return err
	}
	return p.Validate(next, override)
}

package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
)

// CronTarget identifies an executor target (instance, project, session_key)
// used for queue-dispatched cron primary or fallback routing.
type CronTarget struct {
	Instance   string `json:"instance"`
	Project    string `json:"project"`
	SessionKey string `json:"session_key"`
}

// ParseCronTarget parses a CronTarget from JSON object or
// "instance|project|session_key" / "instance/project/session_key".
func ParseCronTarget(raw string) (CronTarget, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return CronTarget{}, fmt.Errorf("cron target is empty")
	}
	if strings.HasPrefix(s, "{") {
		var t CronTarget
		if err := json.Unmarshal([]byte(s), &t); err != nil {
			return CronTarget{}, fmt.Errorf("invalid cron target JSON: %w", err)
		}
		t = normalizeCronTarget(t)
		if err := validateCronTarget(t, "target"); err != nil {
			return CronTarget{}, err
		}
		return t, nil
	}
	sep := "/"
	if strings.Contains(s, "|") {
		sep = "|"
	}
	parts := strings.SplitN(s, sep, 3)
	if len(parts) != 3 {
		return CronTarget{}, fmt.Errorf("invalid cron target %q (want instance/project/session_key or instance|project|session_key)", raw)
	}
	t := CronTarget{
		Instance:   strings.TrimSpace(parts[0]),
		Project:    strings.TrimSpace(parts[1]),
		SessionKey: strings.TrimSpace(parts[2]),
	}
	if err := validateCronTarget(t, "target"); err != nil {
		return CronTarget{}, err
	}
	return t, nil
}

func normalizeCronTarget(t CronTarget) CronTarget {
	return CronTarget{
		Instance:   strings.TrimSpace(t.Instance),
		Project:    strings.TrimSpace(t.Project),
		SessionKey: strings.TrimSpace(t.SessionKey),
	}
}

func validateCronTarget(t CronTarget, label string) error {
	if strings.TrimSpace(t.Instance) == "" || strings.TrimSpace(t.Project) == "" || strings.TrimSpace(t.SessionKey) == "" {
		return fmt.Errorf("%s requires non-empty instance, project and session_key", label)
	}
	return nil
}

// CronJob represents a persisted scheduled task.
type CronJob struct {
	// Copied across ordinary edits. A delete followed by a new add, even
	// with identical on-disk fields, must retire outstanding callbacks.
	generation uint64

	ID                 string       `json:"id"`
	Project            string       `json:"project"`
	SessionKey         string       `json:"session_key"`
	CronExpr           string       `json:"cron_expr"`
	Prompt             string       `json:"prompt"`
	Exec               string       `json:"exec,omitempty"`     // shell command; mutually exclusive with Prompt
	WorkDir            string       `json:"work_dir,omitempty"` // working directory for exec; empty = agent work_dir
	Description        string       `json:"description"`
	Enabled            bool         `json:"enabled"`
	Silent             *bool        `json:"silent,omitempty"` // suppress start notification; nil = use global default
	Mute               bool         `json:"mute,omitempty"`   // suppress ALL messages (start + result); job runs silently
	QueueDispatch      bool         `json:"queue_dispatch,omitempty"`
	QueueBoardSnapshot string       `json:"queue_board_snapshot,omitempty"`
	PrimaryExecutor    *CronTarget  `json:"primary_executor,omitempty"`
	FallbackExecutors  []CronTarget `json:"fallback_executors,omitempty"`
	FallbackKey        string       `json:"fallback_key,omitempty"`
	SessionMode        string       `json:"session_mode,omitempty"` // "" or "reuse" = share active session; "new_per_run" = fresh session each run
	Mode               string       `json:"mode,omitempty"`         // permission mode override for this job; "" = use project default
	TimeoutMins        *int         `json:"timeout_mins,omitempty"` // nil = default 30m wait; 0 = no limit; >0 = minutes
	CreatedAt          time.Time    `json:"created_at"`
	LastStartedAt      time.Time    `json:"last_started_at,omitempty"`
	LastRun            time.Time    `json:"last_run,omitempty"`
	LastError          string       `json:"last_error,omitempty"`
}

// IsShellJob returns true if the job runs a shell command directly.
func (j *CronJob) IsShellJob() bool {
	return j.Exec != ""
}

const defaultCronJobTimeout = 30 * time.Minute

var (
	ErrCronJobNotFound     = errors.New("cron job not found")
	ErrCronProjectNotFound = errors.New("cron project not found")
)

// ExecutionTimeout returns how long the scheduler waits for the job goroutine to finish.
// nil TimeoutMins uses 30 minutes. *TimeoutMins == 0 means wait without a time limit.
// *TimeoutMins > 0 means that many minutes.
func (j *CronJob) ExecutionTimeout() time.Duration {
	if j.TimeoutMins == nil {
		return defaultCronJobTimeout
	}
	if *j.TimeoutMins <= 0 {
		return 0
	}
	return time.Duration(*j.TimeoutMins) * time.Minute
}

// UsesNewSessionPerRun reports whether each cron run should use a new engine session
// instead of reusing the active session for the session_key.
func (j *CronJob) UsesNewSessionPerRun() bool {
	return NormalizeCronSessionMode(j.SessionMode) == "new_per_run"
}

// NormalizeCronSessionMode maps CLI/API aliases to canonical values ("", "new_per_run").
// Returns the original string if unrecognized (caller should validate).
func NormalizeCronSessionMode(s string) string {
	s = strings.TrimSpace(s)
	low := strings.ToLower(s)
	switch low {
	case "", "reuse":
		return ""
	case "new_per_run", "new-per-run":
		return "new_per_run"
	default:
		return s
	}
}

// Keep explicit reuse distinct from inheriting the scheduler default. Timer
// jobs continue to use NormalizeCronSessionMode without this distinction.
func cronJobSessionMode(mode string) string {
	if strings.EqualFold(strings.TrimSpace(mode), "reuse") {
		return "reuse"
	}
	return NormalizeCronSessionMode(mode)
}

const maxCronTimeoutMins = int64((1<<63 - 1) / time.Minute)

func validateCronJob(j *CronJob) error {
	return validateCronChange(nil, j)
}

func sameCronValue[T comparable](a, b *T) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}

// Apply the same structural checks to API writes and external edits. A new
// task is checked in full. Unchanged fields of a legacy task must not prevent
// cleanup or make an unrelated task impossible to reload.
func validateCronChange(prev, j *CronJob) error {
	if prev == nil || j.Project != prev.Project || j.SessionKey != prev.SessionKey {
		if strings.TrimSpace(j.SessionKey) == "" {
			return errors.New("session_key is required")
		}
		if strings.TrimSpace(j.Project) == "" {
			return errors.New("project is required")
		}
	}
	payloadChanged := prev == nil || j.Prompt != prev.Prompt || j.Exec != prev.Exec
	if payloadChanged && (j.Prompt == "") == (j.Exec == "") {
		return errors.New("cron requires exactly one of prompt or exec")
	}
	if prev == nil || j.SessionMode != prev.SessionMode || j.Mode != prev.Mode {
		if err := validateCronModes(j); err != nil {
			return err
		}
	}
	if j.TimeoutMins != nil && (prev == nil || !sameCronValue(j.TimeoutMins, prev.TimeoutMins)) {
		if *j.TimeoutMins < 0 || int64(*j.TimeoutMins) > maxCronTimeoutMins {
			return fmt.Errorf("timeout_mins must be >= 0 and <= %d", maxCronTimeoutMins)
		}
	}
	if payloadChanged || j.QueueDispatch != prev.QueueDispatch || j.QueueBoardSnapshot != prev.QueueBoardSnapshot ||
		j.FallbackKey != prev.FallbackKey || !sameCronValue(j.PrimaryExecutor, prev.PrimaryExecutor) ||
		!slices.Equal(j.FallbackExecutors, prev.FallbackExecutors) {
		return validateCronQueue(j)
	}
	return nil
}

func (j *CronJob) clone() *CronJob {
	if j == nil {
		return nil
	}
	cp := *j
	if j.TimeoutMins != nil {
		v := *j.TimeoutMins
		cp.TimeoutMins = &v
	}
	if j.Silent != nil {
		v := *j.Silent
		cp.Silent = &v
	}
	if j.PrimaryExecutor != nil {
		p := *j.PrimaryExecutor
		cp.PrimaryExecutor = &p
	}
	if len(j.FallbackExecutors) > 0 {
		cp.FallbackExecutors = append([]CronTarget(nil), j.FallbackExecutors...)
	} else {
		cp.FallbackExecutors = nil
	}
	return &cp
}

func validateCronQueue(job *CronJob) error {
	if !validQueueBoard(job.QueueBoardSnapshot) {
		return fmt.Errorf("queue_board_snapshot must be A, B or DH")
	}
	if job.QueueBoardSnapshot != "" && !job.QueueDispatch {
		return fmt.Errorf("queue_board_snapshot requires queue_dispatch=true")
	}
	hasFallbackCfg := job.PrimaryExecutor != nil || len(job.FallbackExecutors) > 0 || strings.TrimSpace(job.FallbackKey) != ""
	if hasFallbackCfg && !job.QueueDispatch {
		return fmt.Errorf("primary_executor, fallback_executors and fallback_key require queue_dispatch=true")
	}
	if job.QueueDispatch && (job.IsShellJob() || strings.TrimSpace(job.Prompt) == "") {
		return fmt.Errorf("queue_dispatch requires a prompt job")
	}
	if key := strings.TrimSpace(job.FallbackKey); key != "" {
		if strings.ContainsAny(key, ": \t\r\n") {
			return fmt.Errorf("fallback_key %q must not contain ':' or whitespace", key)
		}
	}
	job.FallbackKey = strings.TrimSpace(job.FallbackKey)
	if job.PrimaryExecutor != nil {
		norm := normalizeCronTarget(*job.PrimaryExecutor)
		job.PrimaryExecutor = &norm
		if err := validateCronTarget(norm, "primary_executor"); err != nil {
			return err
		}
	}
	if len(job.FallbackExecutors) > 0 {
		seen := make([]CronTarget, 0, len(job.FallbackExecutors)+1)
		if job.PrimaryExecutor != nil {
			seen = append(seen, *job.PrimaryExecutor)
		}
		normalized := make([]CronTarget, len(job.FallbackExecutors))
		for i, raw := range job.FallbackExecutors {
			fb := normalizeCronTarget(raw)
			if err := validateCronTarget(fb, fmt.Sprintf("fallback_executors[%d]", i)); err != nil {
				return err
			}
			for _, prev := range seen {
				if prev == fb {
					return fmt.Errorf("fallback_executors[%d] duplicates an earlier target (%s/%s)", i, fb.Instance, fb.Project)
				}
			}
			normalized[i] = fb
			seen = append(seen, fb)
		}
		job.FallbackExecutors = normalized
	}
	return nil
}

// Only explicit JSON field names are writable. Reflection would let aliases
// such as CronExpr bypass the policy check and ID bypass read-only checks.
func updateJobField(job *CronJob, field string, value any) error {
	switch field {
	case "id", "created_at", "last_started_at", "last_run", "last_error":
		return fmt.Errorf("cron field %q is read-only", field)
	case "project":
		if v, ok := value.(string); ok {
			job.Project = v
			return nil
		}
	case "session_key":
		if v, ok := value.(string); ok {
			job.SessionKey = v
			return nil
		}
	case "cron_expr":
		if v, ok := value.(string); ok {
			job.CronExpr = v
			return nil
		}
	case "prompt":
		if v, ok := value.(string); ok {
			job.Prompt = v
			return nil
		}
	case "exec":
		if v, ok := value.(string); ok {
			job.Exec = v
			return nil
		}
	case "work_dir":
		if v, ok := value.(string); ok {
			job.WorkDir = v
			return nil
		}
	case "description":
		if v, ok := value.(string); ok {
			job.Description = v
			return nil
		}
	case "enabled":
		if v, ok := value.(bool); ok {
			job.Enabled = v
			return nil
		}
	case "silent":
		if v, ok := value.(bool); ok {
			job.Silent = &v
			return nil
		}
	case "mute":
		if v, ok := value.(bool); ok {
			job.Mute = v
			return nil
		}
	case "queue_dispatch":
		if v, ok := value.(bool); ok {
			job.QueueDispatch = v
			return nil
		}
	case "queue_board_snapshot":
		if v, ok := value.(string); ok {
			job.QueueBoardSnapshot = v
			return nil
		}
	case "fallback_key":
		if v, ok := value.(string); ok {
			job.FallbackKey = strings.TrimSpace(v)
			return nil
		}
	case "primary_executor":
		if value == nil {
			job.PrimaryExecutor = nil
			return nil
		}
		switch v := value.(type) {
		case string:
			if strings.TrimSpace(v) == "" {
				job.PrimaryExecutor = nil
				return nil
			}
			t, err := ParseCronTarget(v)
			if err != nil {
				return err
			}
			job.PrimaryExecutor = &t
			return nil
		case *CronTarget:
			// An equal-value edit may skip normalization. Never publish the
			// caller's pointer, even when the target itself has not changed.
			job.PrimaryExecutor = nil
			if v != nil {
				target := *v
				job.PrimaryExecutor = &target
			}
			return nil
		case CronTarget:
			t := v
			job.PrimaryExecutor = &t
			return nil
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				return err
			}
			var t CronTarget
			if err := json.Unmarshal(raw, &t); err != nil {
				return err
			}
			job.PrimaryExecutor = &t
			return nil
		}
	case "fallback_executors":
		if value == nil {
			job.FallbackExecutors = nil
			return nil
		}
		switch v := value.(type) {
		case string:
			s := strings.TrimSpace(v)
			if s == "" {
				job.FallbackExecutors = nil
				return nil
			}
			if strings.HasPrefix(s, "[") {
				var list []CronTarget
				if err := json.Unmarshal([]byte(s), &list); err != nil {
					return err
				}
				job.FallbackExecutors = list
				return nil
			}
			parts := strings.Split(s, ",")
			list := make([]CronTarget, 0, len(parts))
			for _, part := range parts {
				t, err := ParseCronTarget(part)
				if err != nil {
					return err
				}
				list = append(list, t)
			}
			job.FallbackExecutors = list
			return nil
		case []CronTarget:
			job.FallbackExecutors = append([]CronTarget(nil), v...)
			return nil
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				return err
			}
			var list []CronTarget
			if err := json.Unmarshal(raw, &list); err != nil {
				return err
			}
			job.FallbackExecutors = list
			return nil
		}
	case "session_mode":
		if v, ok := value.(string); ok {
			job.SessionMode = cronJobSessionMode(v)
			return nil
		}
	case "mode":
		if v, ok := value.(string); ok {
			job.Mode = v
			return nil
		}
	case "timeout_mins":
		if v, ok := value.(float64); ok {
			if v != float64(int(v)) {
				return errors.New("timeout_mins must be an integer")
			}
			value = int(v)
		}
		if n, ok := value.(int); ok && n >= 0 && int64(n) <= maxCronTimeoutMins {
			job.TimeoutMins = &n
			return nil
		}
	}
	return fmt.Errorf("unknown or invalid field: %s", field)
}

// CronScheduler runs cron jobs by injecting synthetic messages into engines.
type CronScheduler struct {
	store              *CronStore
	cron               *cron.Cron
	engines            map[string]*Engine // project name → engine
	mu                 sync.RWMutex
	entries            map[string]*cronRegistration
	policy             CronPolicy
	watchCancel        chan struct{}
	watchDone          chan struct{}
	reloadInterval     time.Duration
	defaultSilent      bool   // global default for suppressing cron start notifications
	defaultSessionMode string // global default session mode; "" = reuse, "new_per_run" = fresh session each run
}

func NewCronScheduler(store *CronStore) *CronScheduler {
	cs := &CronScheduler{
		store:          store,
		cron:           cron.New(),
		engines:        make(map[string]*Engine),
		entries:        make(map[string]*cronRegistration),
		policy:         DefaultCronPolicy(),
		reloadInterval: 5 * time.Second,
	}
	if store != nil {
		defer store.beginWrite()()
		store.scheduler = cs
	}
	return cs
}

func (cs *CronScheduler) SetPolicy(p CronPolicy) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	p.Location = nil // the live scheduler always runs in the daemon's local time
	cs.policy = cloneCronPolicy(p)
}

func (cs *CronScheduler) Policy() CronPolicy {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cloneCronPolicy(cs.policy)
}

func cloneCronPolicy(p CronPolicy) CronPolicy {
	p.AllowlistIDs = append([]string(nil), p.AllowlistIDs...)
	p.AllowlistDescTokens = append([]string(nil), p.AllowlistDescTokens...)
	return p
}

func (cs *CronScheduler) RegisterEngine(name string, e *Engine) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.engines[name] = e
}

func (cs *CronScheduler) SetDefaultSilent(silent bool) {
	cs.defaultSilent = silent
}

func (cs *CronScheduler) SetDefaultSessionMode(mode string) {
	cs.defaultSessionMode = NormalizeCronSessionMode(mode)
}

// IsSilent returns whether the cron job should suppress the start notification.
func (cs *CronScheduler) IsSilent(job *CronJob) bool {
	if job.Silent != nil {
		return *job.Silent
	}
	return cs.defaultSilent
}

// UsesNewSession returns whether the job should create a fresh session per run,
// considering both the job-level setting and the global default.
func (cs *CronScheduler) UsesNewSession(job *CronJob) bool {
	if job.SessionMode != "" {
		return job.UsesNewSessionPerRun()
	}
	return cs.defaultSessionMode == "new_per_run"
}

func (cs *CronScheduler) AddJob(job *CronJob) error {
	return cs.addJob(job, false)
}

func (cs *CronScheduler) addJob(job *CronJob, override bool) error {
	return cs.store.add(job, override)
}

func (cs *CronScheduler) RemoveJob(id string) bool { return cs.store.Remove(id) }

func (cs *CronScheduler) EnableJob(id string) error { return cs.UpdateJob(id, "enabled", true) }

func (cs *CronScheduler) DisableJob(id string) error { return cs.UpdateJob(id, "enabled", false) }

func (cs *CronScheduler) UpdateJob(id, field string, value any) error {
	return cs.updateJob(id, map[string]any{field: value}, false)
}

func (cs *CronScheduler) updateJob(id string, fields map[string]any, override bool, checks ...func(*CronJob) error) error {
	return cs.store.editFields(id, fields, override, checks...)
}

func (cs *CronScheduler) Store() *CronStore {
	return cs.store
}

// NextRun returns the next scheduled run time for a job, or zero if not scheduled.
func (cs *CronScheduler) NextRun(jobID string) time.Time {
	cs.mu.RLock()
	entry, clock := cs.entries[jobID], cs.cron
	cs.mu.RUnlock()
	if entry == nil {
		return time.Time{}
	}
	return clock.Entry(entry.id).Next
}

// RunJobNow triggers a persisted cron job immediately in the background.
// Disabled jobs are allowed to run manually; only scheduled executions enforce Enabled.
func (cs *CronScheduler) RunJobNow(id string) error {
	return cs.runJob(id, nil, true)
}

var errCronShellRequiresAdmin = errors.New("cron shell job requires admin")

// Refresh, authorize and claim one snapshot before acknowledging a manual run.
// The scheduler passes its registration so a late callback cannot start a
// replacement with the same ID. Neither path runs an agent under a store lock.
func (cs *CronScheduler) runJob(id string, registration *cronRegistration, allowShell bool) error {
	manual := registration == nil
	triggeredAt := time.Now()
	var job *CronJob
	var engine *Engine
	err := cs.store.MarkStarted(id, triggeredAt, func(current *CronJob) error {
		if !manual && (!current.Enabled || cs.entries[id] != registration || cs.watchCancel == nil) {
			return errCronSuperseded
		}
		if current.IsShellJob() && !allowShell {
			return errCronShellRequiresAdmin
		}
		cs.mu.RLock()
		engine = cs.engines[current.Project]
		cs.mu.RUnlock()
		job = current
		if engine == nil {
			return fmt.Errorf("%w: %q", ErrCronProjectNotFound, current.Project)
		}
		return nil
	})
	if err != nil {
		if !manual && errors.Is(err, ErrCronProjectNotFound) {
			cs.store.markRun(id, err, job)
		}
		return err
	}
	if manual {
		go cs.executeJob(engine, job, triggeredAt, true)
	} else {
		cs.executeJob(engine, job, triggeredAt, false)
	}
	return nil
}

func (cs *CronScheduler) executeJob(engine *Engine, job *CronJob, triggeredAt time.Time, manual bool) {
	slog.Info("cron: executing job", "id", job.ID, "project", job.Project, "manual", manual, "prompt", truncateStr(job.Prompt, 60))

	done := make(chan error, 1)
	go func() {
		done <- engine.executeCronJobAt(job, triggeredAt)
	}()

	var err error
	timeout := job.ExecutionTimeout()
	if timeout > 0 {
		select {
		case err = <-done:
		case <-time.After(timeout):
			err = fmt.Errorf("job timed out after %v", timeout)
		}
	} else {
		err = <-done
	}

	if errors.Is(err, ErrQueuedForBusySession) {
		cs.store.markRun(job.ID, nil, job)
		slog.Info("cron: job queued", "id", job.ID, "manual", manual)
		return
	}

	cs.store.markRun(job.ID, err, job)

	if err != nil {
		slog.Error("cron: job failed", "id", job.ID, "manual", manual, "error", err)
	} else {
		slog.Info("cron: job completed", "id", job.ID, "manual", manual)
	}
}

// mutePlatform wraps a Platform and discards all outgoing messages.
// Used for muted cron jobs that should execute without sending chat messages.
type mutePlatform struct {
	Platform
}

func (m *mutePlatform) Reply(_ context.Context, _ any, _ string) error { return nil }
func (m *mutePlatform) Send(_ context.Context, _ any, _ string) error  { return nil }

func GenerateCronID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Errorf("generate cron id: %w", err))
	}
	return hex.EncodeToString(b)
}

func truncateStr(s string, n int) string {
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n]) + "..."
}

var cronWeekdays = map[Language][7]string{
	LangEnglish:            {"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"},
	LangChinese:            {"周日", "周一", "周二", "周三", "周四", "周五", "周六"},
	LangTraditionalChinese: {"週日", "週一", "週二", "週三", "週四", "週五", "週六"},
	LangJapanese:           {"日曜", "月曜", "火曜", "水曜", "木曜", "金曜", "土曜"},
	LangSpanish:            {"domingo", "lunes", "martes", "miércoles", "jueves", "viernes", "sábado"},
}

var cronMonths = map[Language][13]string{
	LangEnglish:            {"", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"},
	LangChinese:            {"", "1月", "2月", "3月", "4月", "5月", "6月", "7月", "8月", "9月", "10月", "11月", "12月"},
	LangTraditionalChinese: {"", "1月", "2月", "3月", "4月", "5月", "6月", "7月", "8月", "9月", "10月", "11月", "12月"},
	LangJapanese:           {"", "1月", "2月", "3月", "4月", "5月", "6月", "7月", "8月", "9月", "10月", "11月", "12月"},
	LangSpanish:            {"", "ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"},
}

func cronLangNames(lang Language) (weekdays [7]string, months [13]string) {
	if w, ok := cronWeekdays[lang]; ok {
		weekdays = w
	} else {
		weekdays = cronWeekdays[LangEnglish]
	}
	if m, ok := cronMonths[lang]; ok {
		months = m
	} else {
		months = cronMonths[LangEnglish]
	}
	return
}

func isZhLikeLang(lang Language) bool {
	return lang == LangChinese || lang == LangTraditionalChinese || lang == LangJapanese
}

// parseStep parses a cron step field like "*/5" and returns (5, true).
func parseStep(field string) (int, bool) {
	if !strings.HasPrefix(field, "*/") {
		return 0, false
	}
	var n int
	if _, err := fmt.Sscanf(field[2:], "%d", &n); err == nil && n > 0 {
		return n, true
	}
	return 0, false
}

// CronExprToHuman converts a standard 5-field cron expression to a human-readable string.
func CronExprToHuman(expr string, lang Language) string {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return expr
	}
	minute, hour, dom, month, dow := fields[0], fields[1], fields[2], fields[3], fields[4]
	weekdays, months := cronLangNames(lang)
	cjk := isZhLikeLang(lang)
	allWild := dom == "*" && month == "*" && dow == "*"

	// Pure interval: */N * * * * → "Every N minutes"
	if minStep, ok := parseStep(minute); ok && hour == "*" && allWild {
		switch lang {
		case LangChinese:
			return fmt.Sprintf("每%d分钟", minStep)
		case LangTraditionalChinese:
			return fmt.Sprintf("每%d分鐘", minStep)
		case LangJapanese:
			return fmt.Sprintf("%d分ごと", minStep)
		case LangSpanish:
			return fmt.Sprintf("Cada %d min", minStep)
		default:
			return fmt.Sprintf("Every %d min", minStep)
		}
	}

	// Hour interval: M */N * * * → "Every N hours (:MM)"
	if hourStep, ok := parseStep(hour); ok && allWild {
		m := padZero(minute)
		if minute == "*" {
			m = "00"
		}
		switch lang {
		case LangChinese:
			return fmt.Sprintf("每%d小时 (:%s)", hourStep, m)
		case LangTraditionalChinese:
			return fmt.Sprintf("每%d小時 (:%s)", hourStep, m)
		case LangJapanese:
			return fmt.Sprintf("%d時間ごと (:%s)", hourStep, m)
		case LangSpanish:
			return fmt.Sprintf("Cada %d h (:%s)", hourStep, m)
		default:
			return fmt.Sprintf("Every %d h (:%s)", hourStep, m)
		}
	}

	var parts []string

	// Weekday
	if dow != "*" {
		if n, err := strconv.Atoi(dow); err == nil && n >= 0 && n <= 6 {
			if cjk {
				parts = append(parts, weekdays[n])
			} else {
				parts = append(parts, "Every "+weekdays[n])
			}
		} else {
			parts = append(parts, "weekday("+dow+")")
		}
	}

	// Month
	if month != "*" {
		if n, err := strconv.Atoi(month); err == nil && n >= 1 && n <= 12 {
			parts = append(parts, months[n])
		}
	}

	// Day of month
	if dom != "*" {
		if cjk {
			parts = append(parts, dom+"日")
		} else {
			parts = append(parts, "day "+dom)
		}
	}

	// Time
	if hour != "*" && minute != "*" {
		if minStep, ok := parseStep(minute); ok {
			switch lang {
			case LangChinese, LangTraditionalChinese:
				parts = append(parts, fmt.Sprintf("%s时 每%d分钟", padZero(hour), minStep))
			case LangJapanese:
				parts = append(parts, fmt.Sprintf("%s時 %d分ごと", padZero(hour), minStep))
			default:
				parts = append(parts, fmt.Sprintf("hour %s every %d min", padZero(hour), minStep))
			}
		} else {
			parts = append(parts, fmt.Sprintf("%s:%s", padZero(hour), padZero(minute)))
		}
	} else if hour != "*" {
		if cjk {
			parts = append(parts, hour+"時")
		} else {
			parts = append(parts, "hour "+hour)
		}
	} else if minute != "*" {
		if minStep, ok := parseStep(minute); ok {
			switch lang {
			case LangChinese:
				parts = append(parts, fmt.Sprintf("每%d分钟", minStep))
			case LangTraditionalChinese:
				parts = append(parts, fmt.Sprintf("每%d分鐘", minStep))
			case LangJapanese:
				parts = append(parts, fmt.Sprintf("%d分ごと", minStep))
			default:
				parts = append(parts, fmt.Sprintf("every %d min", minStep))
			}
		} else {
			switch lang {
			case LangChinese, LangTraditionalChinese:
				parts = append(parts, "每小时第"+minute+"分")
			case LangJapanese:
				parts = append(parts, "毎時"+minute+"分")
			default:
				parts = append(parts, "minute "+minute+" of every hour")
			}
		}
	}

	// Frequency hint
	if allWild {
		switch lang {
		case LangChinese, LangTraditionalChinese:
			return "每天 " + strings.Join(parts, " ")
		case LangJapanese:
			return "毎日 " + strings.Join(parts, " ")
		case LangSpanish:
			return "Diario " + strings.Join(parts, " ")
		default:
			return "Daily at " + strings.Join(parts, " ")
		}
	}
	if dow != "*" && month == "*" && dom == "*" {
		switch lang {
		case LangChinese, LangTraditionalChinese:
			return "每" + strings.Join(parts, " ")
		case LangJapanese:
			return "毎" + strings.Join(parts, " ")
		default:
			return strings.Join(parts, " at ")
		}
	}
	if dom != "*" && month == "*" && dow == "*" {
		switch lang {
		case LangChinese, LangTraditionalChinese:
			return "每月" + strings.Join(parts, " ")
		case LangJapanese:
			return "毎月" + strings.Join(parts, " ")
		case LangSpanish:
			return "Mensual, " + strings.Join(parts, ", ")
		default:
			return "Monthly, " + strings.Join(parts, ", ")
		}
	}

	if cjk {
		return strings.Join(parts, " ")
	}
	return strings.Join(parts, ", ")
}

func padZero(s string) string {
	if len(s) == 1 {
		return "0" + s
	}
	return s
}

package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The current board is a name. The M2 caller also sends an object containing
// the old board display metadata.
type queueBoard struct {
	Name string `json:"name"`
	Line string `json:"line"`
	Item string `json:"item"`
	Due  string `json:"due"`
}

func (b *queueBoard) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		return json.Unmarshal(data, &b.Name)
	}
	type board queueBoard
	return json.Unmarshal(data, (*board)(b))
}

func (it *queueItem) applyBoard(board *queueBoard) {
	if board == nil {
		return
	}
	it.Board = board.Name
	if it.Title == "" {
		it.Title = board.Item
	}
	if it.Line == "" {
		it.Line = board.Line
	}
	if it.Due == "" {
		it.Due = board.Due
	}
}

// Waiting on queue entries is structured; a completed blocker records the
// literal explanation from the executor's first line.
type queueWaits struct {
	IDs  []string
	Text string
}

func (w *queueWaits) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		return json.Unmarshal(data, &w.Text)
	}
	return json.Unmarshal(data, &w.IDs)
}

func (w *queueWaits) MarshalJSON() ([]byte, error) {
	if w.IDs == nil {
		return json.Marshal(w.Text)
	}
	return json.Marshal(w.IDs)
}

func (w *queueWaits) empty() bool {
	return w == nil || (w.Text == "" && len(w.IDs) == 0)
}

func (w *queueWaits) dependencies() []string {
	if w == nil {
		return nil
	}
	return w.IDs
}

func (c *queueCenter) dependenciesDoneLocked(w *queueWaits) bool {
	// A persisted legacy wait explanation has no dependency IDs. Keep
	// such active items on hold until an operator replaces the wait.
	if w != nil && w.Text != "" {
		return false
	}
	for _, id := range w.dependencies() {
		if dep := c.items[id]; dep == nil || dep.Status != queueStatusDone {
			return false
		}
	}
	return true
}

func validQueueState(s string) bool {
	switch s {
	case queueStatusQueued, queueStatusRunning, queueStatusDone, queueStatusCancelled:
		return true
	}
	return false
}

func queueStateFilter(s string) string {
	switch s {
	case "queued", "timed_out", "failed":
		return queueStatusQueued
	case "running":
		return queueStatusRunning
	case "done":
		return queueStatusDone
	case "cancelled":
		return queueStatusCancelled
	}
	return s
}

func validQueuePriority(s string) bool {
	switch s {
	case "", "high", "normal", "P0", "P1", "P2", "P3":
		return true
	}
	return false
}

func queuePriority(s string) string {
	switch s {
	case "high":
		return "P0"
	case "", "normal":
		return "P2"
	}
	return s
}

// ParseQueueDue parses a queue deadline in RFC3339 or Beijing local time.
func ParseQueueDue(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if t, err := time.ParseInLocation("2006-01-02 15:04", s, queueZone); err == nil {
		return t, nil
	}
	if t, err := time.ParseInLocation("2006-01-02", s, queueZone); err == nil {
		return t, nil
	}
	return time.Time{}, errors.New("due must be RFC3339, YYYY-MM-DD HH:MM or YYYY-MM-DD (Beijing)")
}

func validQueueBoard(board string) bool {
	return board == "" || board == "A" || board == "B" || board == "DH"
}

func (it *queueItem) validateBoard() error {
	if !validQueueBoard(it.Board) {
		return errors.New("board must be A, B or DH")
	}
	if !validQueueBoard(it.BoardSnapshot) {
		return fmt.Errorf("board_snapshot must be A, B or DH")
	}
	_, err := ParseQueueDue(it.Due)
	return err
}

func queueEvidence(existing, added []string, reason string) []string {
	for _, text := range added {
		if text = strings.TrimSpace(text); text != "" {
			existing = append(existing, text)
		}
	}
	if reason != "" {
		existing = append(existing, reason)
	}
	return existing
}

type queuePatchRequest struct {
	Prompt   *string         `json:"prompt"`
	Priority *string         `json:"priority"`
	Board    *queueBoard     `json:"board"`
	Line     *string         `json:"line"`
	Due      *string         `json:"due"`
	State    string          `json:"state"`
	Reason   string          `json:"reason"`
	Evidence []string        `json:"evidence"`
	WaitsOn  json.RawMessage `json:"waits_on"`
	Executor json.RawMessage `json:"executor"`
}

func (c *queueCenter) cancel(id, reason string) (*queueItem, int, error) {
	return c.patch(id, queuePatchRequest{State: queueStatusCancelled, Reason: reason})
}

func (c *queueCenter) patch(id string, req queuePatchRequest) (*queueItem, int, error) {
	bad := func(text string) (*queueItem, int, error) { return nil, http.StatusBadRequest, errors.New(text) }
	if req.Prompt != nil && strings.TrimSpace(*req.Prompt) == "" {
		return bad("prompt cannot be empty")
	}
	if req.Priority != nil && !validQueuePriority(*req.Priority) {
		return bad("priority must be P0, P1, P2 or P3")
	}
	if req.State != "" && !validQueueState(req.State) {
		return bad("unknown state")
	}
	reason := strings.TrimSpace(req.Reason)
	added := queueEvidence(nil, req.Evidence, "")
	if req.Due != nil && reason == "" {
		return bad("changing due requires a reason")
	}
	var waits *queueWaits
	if req.WaitsOn != nil && json.Unmarshal(req.WaitsOn, &waits) != nil {
		return bad("waits_on must be a list of item IDs")
	}
	var executor *queueSource
	if req.Executor != nil {
		if err := json.Unmarshal(req.Executor, &executor); err != nil || (executor != nil && !queueTargetValid(executor)) {
			return bad("executor must have instance, project and session_key")
		}
		if executor != nil {
			if code, err := c.checkTarget(executor); err != nil {
				return nil, code, err
			}
		}
	}

	var views map[string]queueView
	if c.views != nil && (req.State != "" || req.Executor != nil) {
		views = c.views()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	it := c.items[id]
	if it == nil {
		return nil, http.StatusNotFound, errors.New("item not found")
	}
	conflict := func(text string) (*queueItem, int, error) { return nil, http.StatusConflict, errors.New(text) }
	if it.Status == queueStatusDone || it.Status == queueStatusCancelled {
		return conflict("finished items cannot be changed")
	}
	now := c.now()
	reconciledStale := ""
	if it.hasDispatchedTurn() &&
		(req.State != "" || req.Prompt != nil || req.Priority != nil || req.Executor != nil || req.WaitsOn != nil) {
		canReconcile := req.State == queueStatusDone || req.State == queueStatusCancelled || req.State == queueStatusQueued
		if canReconcile && views != nil {
			reconciledStale = c.staleDispatchedTurnReasonLocked(it, views[it.Instance], now)
		}
		if reconciledStale == "" {
			return conflict("turn is running; use /stop")
		}
	}
	if req.State == queueStatusRunning && it.Status == queueStatusQueued && (it.Executor != nil || executor != nil) {
		return conflict("assigned items enter 进行中 through dispatch")
	}
	if (req.State == queueStatusDone || req.State == queueStatusCancelled) && reason == "" && len(added) == 0 {
		return bad("completion or cancellation requires evidence or a reason")
	}

	next := it.clone()
	var changed []string
	if reconciledStale != "" {
		next.DispatchedAt, next.ExecutionStartedAt = nil, nil
		next.CoalescedCompletions = nil
		next.CheckRestart, next.RestartPending = false, false
		next.clearStall()
		next.LastError = ""
		next.note(now, next.Status, "reconciled stale turn: "+reconciledStale)
		if req.State == queueStatusQueued {
			next.Status = queueStatusQueued
			next.StartedAt = nil
			next.TurnID, next.Attempt = "", ""
			next.clearCompletionPreempt()
			if executor == nil {
				next.Executor = nil
				next.LastError = reconciledStale
			}
			changed = append(changed, "state")
		}
	} else if req.State == queueStatusQueued && next.Status == queueStatusRunning && next.Executor == nil {
		// Allow atomic PATCH {"state":"待办","executor":{...}} on manual 进行中 / legacy WAL zombie cards.
		next.Status = queueStatusQueued
		next.DispatchedAt, next.StartedAt, next.ExecutionStartedAt = nil, nil, nil
		next.TurnID, next.Attempt, next.LastError = "", "", ""
		next.CoalescedCompletions = nil
		next.CheckRestart, next.RestartPending = false, false
		next.clearCompletionPreempt()
		next.clearStall()
		changed = append(changed, "state")
	}
	if req.Prompt != nil && *req.Prompt != next.Prompt {
		next.Prompt = *req.Prompt
		changed = append(changed, "prompt")
	}
	if req.Priority != nil && queuePriority(*req.Priority) != next.Priority {
		next.Priority = queuePriority(*req.Priority)
		changed = append(changed, "priority")
	}
	if req.Board != nil {
		if req.Board.Name != "" {
			next.Board = req.Board.Name
		}
		if req.Board.Line != "" {
			next.Line = req.Board.Line
		}
		if req.Board.Item != "" {
			next.Title = req.Board.Item
		}
		if req.Board.Due != "" {
			if reason == "" {
				return bad("changing due requires a reason")
			}
			next.Due = req.Board.Due
		}
		changed = append(changed, "board")
	}
	if req.Line != nil {
		next.Line = *req.Line
		changed = append(changed, "line")
	}
	if req.Due != nil {
		next.Due = *req.Due
		changed = append(changed, "due")
	}
	if req.WaitsOn != nil {
		if err := c.validateWaitsLocked(id, waits); err != nil {
			return nil, http.StatusBadRequest, err
		}
		next.WaitsOn = waits
		if waits.empty() {
			next.WaitsSince = nil
		} else if next.WaitsSince == nil {
			next.WaitsSince = &now
		}
		changed = append(changed, "waits_on")
	}
	if req.Executor != nil {
		if next.Status != queueStatusQueued {
			return conflict("only pending items can be reassigned")
		}
		next.assign(executor)
		if executor == nil || next.lane() != it.lane() {
			next.clearCompletionPreempt()
		}
		if next.RetryHeld && executor != nil {
			next.LastError = ""
		}
		next.RetryHeld, next.CheckRestart, next.RestartPending = false, false, false
		if executor != nil {
			if strings.TrimSpace(next.Prompt) == "" {
				return bad("an assigned item requires a prompt")
			}
			if next.NewSession && cronQueuePrefix(next.IdempotencyKey) == "" {
				if busy, why := c.laneBusyLocked(executor, views, id); busy {
					return nil, http.StatusConflict, fmt.Errorf("%w (%s)", errQueueSessionBusy, why)
				}
			}
			keepsLane := !it.RetryHeld && it.Status == queueStatusQueued && it.Executor != nil && it.lane() == next.lane()
			if !keepsLane && !queueLaneAdmits(c.laneOrderLocked(next.lane()), next.Priority) {
				return nil, http.StatusTooManyRequests, errors.New("session queue is full")
			}
		}
		changed = append(changed, "executor")
	}
	if req.State != "" && req.State != next.Status {
		next.Status = req.State
		next.clearCompletionPreempt()
		next.CoalescedCompletions = nil
		next.CheckRestart, next.RestartPending = false, false
		next.clearStall()
		switch next.Status {
		case queueStatusRunning:
			next.DispatchedAt, next.ExecutionStartedAt = nil, nil
			next.TurnID, next.Attempt, next.LastError = "", "", ""
			next.StartedAt = &now
		case queueStatusQueued:
			next.DispatchedAt, next.StartedAt, next.ExecutionStartedAt = nil, nil, nil
			next.TurnID, next.Attempt, next.LastError = "", "", ""
		case queueStatusDone:
			next.DispatchedAt, next.ExecutionStartedAt = nil, nil
			next.TurnID, next.Attempt, next.LastError = "", "", ""
			next.Result, next.FinishedAt, next.Reason = queueResultDelivered, &now, reason
		case queueStatusCancelled:
			next.DispatchedAt, next.ExecutionStartedAt = nil, nil
			next.TurnID, next.Attempt, next.LastError = "", "", ""
			next.FinishedAt, next.Reason = &now, reason
			if reason == "" {
				next.Reason = added[0]
			}
		}
		changed = append(changed, "state")
	}
	keepsQueuedLane := !it.RetryHeld && it.Status == queueStatusQueued && next.Status == queueStatusQueued &&
		it.Executor != nil && next.Executor != nil && it.lane() == next.lane()
	if keepsQueuedLane && isHighQueuePriority(it.Priority) && !isHighQueuePriority(next.Priority) &&
		len(c.laneOrderLocked(next.lane())) > queueLaneNormalLimit {
		return nil, http.StatusTooManyRequests, errors.New("session queue is full")
	}
	if reason != "" || len(added) != 0 {
		next.Evidence = queueEvidence(next.Evidence, added, reason)
		changed = append(changed, "evidence")
	}
	if err := next.validateBoard(); err != nil {
		return nil, http.StatusBadRequest, err
	}
	if len(changed) == 0 {
		return it.clone(), http.StatusOK, nil
	}
	note := "patched: " + strings.Join(changed, ", ")
	next.note(now, next.Status, note)
	var err error
	switch req.State {
	case queueStatusCancelled:
		err = c.cancelDependenciesLocked(next, note, views)
	case queueStatusDone:
		err = c.finishLocked(next, note)
	default:
		err = c.commitLocked(note, next)
	}
	if err != nil {
		return nil, http.StatusServiceUnavailable, fmt.Errorf("queue state not persisted: %w", err)
	}
	c.signal()
	return next.clone(), http.StatusOK, nil
}

const (
	queueDefaultOrderTerminalWindow      = 7 * 24 * time.Hour
	queueDefaultCompletionTerminalWindow = 24 * time.Hour
)

type queueFilter struct {
	board, line, state, priority, instance, sessionKey, kind, idempotencyKey string
	limit                                                                    int
	after, before                                                            int64
	hasAfter, hasBefore                                                      bool
	since, terminalSince                                                     time.Time
	open, overdue, includeHistory, summary, all, asc                         bool
	defaultTerminalWindow                                                    bool
}

func newQueueFilter(q map[string][]string, limit int, defaultTerminalWindow bool) (queueFilter, error) {
	get := func(k string) string {
		if v := q[k]; len(v) > 0 {
			return v[0]
		}
		return ""
	}
	f := queueFilter{
		board: get("board"), line: get("line"), state: get("state"), priority: get("priority"), limit: limit,
		instance: get("instance"), sessionKey: get("session_key"), kind: get("kind"),
		idempotencyKey: get("idempotency_key"),
		open:           get("open") == "true", overdue: get("overdue") == "true", includeHistory: get("include") == "history",
		summary: true, defaultTerminalWindow: defaultTerminalWindow,
	}
	switch f.kind {
	case "", queueKindOrder, queueKindCompletion:
	default:
		return f, errors.New("unknown kind filter")
	}
	switch get("view") {
	case "", "summary":
		f.summary = true
	case "full":
		f.summary = false
	default:
		return f, errors.New("unknown view filter")
	}
	orderParam := get("order")
	switch orderParam {
	case "", "desc":
		f.asc = false
	case "asc":
		f.asc = true
	default:
		return f, errors.New("unknown order filter")
	}
	switch get("all") {
	case "", "false":
	case "true":
		f.all = true
	default:
		return f, errors.New("all must be true or false")
	}
	if f.state == "" {
		f.state = queueStateFilter(get("status"))
		if f.state == "all" {
			f.state = ""
		}
	}
	if f.state != "" && !validQueueState(f.state) {
		return f, errors.New("unknown state filter")
	}
	if f.priority != "" && !validQueuePriority(f.priority) {
		return f, errors.New("unknown priority filter")
	}
	if f.priority != "" {
		f.priority = queuePriority(f.priority)
	}
	if s := get("since"); s != "" {
		var err error
		f.since, err = time.Parse(time.RFC3339, s)
		if err != nil {
			if f.since, err = time.ParseInLocation("2006-01-02", s, queueZone); err != nil {
				return f, errors.New("since must be RFC3339 or YYYY-MM-DD")
			}
		}
	}
	if s := get("terminal_since"); s != "" {
		if f.all {
			return f, errors.New("cannot combine all=true with terminal_since")
		}
		var err error
		f.terminalSince, err = time.Parse(time.RFC3339, s)
		if err != nil {
			return f, errors.New("terminal_since must be RFC3339")
		}
	}
	if s := get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 {
			return f, errors.New("limit must be a positive integer")
		}
		f.limit = min(n, 1000)
	}
	if s := get("after"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 0 {
			return f, errors.New("after must be a non-negative item seq")
		}
		f.after = n
		f.hasAfter = true
	}
	if s := get("before"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n <= 0 {
			return f, errors.New("before must be a positive item seq")
		}
		f.before = n
		f.hasBefore = true
	}
	// Preserve ascending cursor semantics when callers pass after=<seq> without
	// explicitly selecting order or before=<seq> (also keeps legacy clients safe).
	if orderParam == "" && f.hasAfter && !f.hasBefore {
		f.asc = true
	}
	return f, nil
}

func (f queueFilter) matches(it *queueItem, now time.Time) bool {
	if (f.board != "" && it.Board != f.board) || (f.line != "" && it.Line != f.line) ||
		(f.state != "" && it.Status != f.state) || (f.priority != "" && it.Priority != f.priority) || (f.instance != "" && it.Instance != f.instance) ||
		(f.sessionKey != "" && it.SessionKey != f.sessionKey) || (f.kind != "" && it.Kind != f.kind) ||
		(f.idempotencyKey != "" && it.IdempotencyKey != f.idempotencyKey) ||
		(f.hasAfter && it.Seq <= f.after) || (f.hasBefore && it.Seq >= f.before) ||
		(!f.since.IsZero() && it.CreatedAt.Before(f.since) && (it.FinishedAt == nil || it.FinishedAt.Before(f.since))) {
		return false
	}
	if it.Status == queueStatusDone || it.Status == queueStatusCancelled {
		if f.open || f.overdue {
			return false
		}
		finished := it.CreatedAt
		if it.FinishedAt != nil {
			finished = *it.FinishedAt
		}
		// Closed items use the default 7d (order) / 24h (completion) window unless
		// relaxed via terminal_since=, all=true, or an exact idempotency_key lookup.
		if !f.terminalSince.IsZero() {
			if finished.Before(f.terminalSince) {
				return false
			}
		} else if f.defaultTerminalWindow && !f.all && f.idempotencyKey == "" {
			window := queueDefaultOrderTerminalWindow
			if it.Kind == queueKindCompletion {
				window = queueDefaultCompletionTerminalWindow
			}
			if finished.Before(now.Add(-window)) {
				return false
			}
		}
	}
	if f.overdue {
		due, _ := ParseQueueDue(it.Due)
		return !due.IsZero() && due.Before(now)
	}
	return true
}

func (f queueFilter) listItem(it *queueItem) *queueItem {
	item := *it
	if f.summary {
		if item.Title == "" && item.Prompt != "" {
			first, _, _ := strings.Cut(strings.TrimSpace(item.Prompt), "\n")
			item.Title = queueSummary(first)
		}
		item.Prompt, item.DispatchBody, item.Tail = "", "", ""
		item.DispatchQueue, item.CoalescedCompletions = nil, nil
		item.Steers, item.Evidence, item.History = nil, nil, nil
	} else if !f.includeHistory {
		item.History = nil
	}
	return &item
}

func (c *queueCenter) list(q map[string][]string) ([]*queueItem, error) {
	f, err := newQueueFilter(q, 200, true)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	result := make([]*queueItem, 0)
	preemptNext := make(map[string]bool)
	for _, it := range c.items {
		if id := c.preemptReplacementLocked(it); id != "" {
			preemptNext[id] = true
		}
		if f.matches(it, now) {
			result = append(result, it)
		}
	}
	// Default to newest first (seq DESC) so truncated pages keep recent work.
	// Callers can pass order=asc with after=<seq>, or before=<seq> in DESC mode.
	if f.asc {
		sort.Slice(result, func(i, j int) bool { return result[i].Seq < result[j].Seq })
	} else {
		sort.Slice(result, func(i, j int) bool { return result[i].Seq > result[j].Seq })
	}
	result = result[:min(len(result), f.limit)]
	for i, it := range result {
		item := f.listItem(it)
		item.PreemptNext = preemptNext[it.ID]
		result[i] = item
	}
	return result, nil
}

type queueBottleneck struct {
	Item         *queueItem `json:"item"`
	DependentIDs []string   `json:"dependent_ids"`
	WaitSeconds  int64      `json:"wait_seconds"`
	Reason       string     `json:"reason"`
}

func queueBottleneckCandidate(it *queueItem) bool {
	return it.Kind != queueKindCompletion && (it.Status == queueStatusQueued || it.Status == queueStatusRunning ||
		(it.Status == queueStatusDone && it.Result == queueResultBlocked && it.ResolvedBy == ""))
}

func (c *queueCenter) bottleneck(q map[string][]string) ([]queueBottleneck, error) {
	f, err := newQueueFilter(q, 10, false)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	reverse := make(map[string][]string)
	var candidates []*queueItem
	for _, it := range c.items {
		if !queueBottleneckCandidate(it) {
			continue
		}
		for _, dep := range it.WaitsOn.dependencies() {
			reverse[dep] = append(reverse[dep], it.ID)
		}
		if f.matches(it, now) {
			candidates = append(candidates, it)
		}
	}
	result := make([]queueBottleneck, 0, len(candidates))
	for _, it := range candidates {
		dependents := queueDependents(it.ID, reverse)
		since := it.WaitsSince
		if it.Result != queueResultBlocked {
			if it.Status == queueStatusRunning && it.StartedAt != nil && (since == nil || it.StartedAt.Before(*since)) {
				since = it.StartedAt
			}
			if due, err := ParseQueueDue(it.Due); err == nil && !due.IsZero() && due.Before(now) &&
				(since == nil || due.Before(*since)) {
				since = &due
			}
		}
		var seconds int64
		if since != nil && since.Before(now) {
			seconds = int64(now.Sub(*since) / time.Second)
		}
		reason := fmt.Sprintf("%s · 等待 %d 分钟 · %d 条依赖", it.Status, seconds/60, len(dependents))
		if !it.WaitsOn.empty() {
			waiting := it.WaitsOn.Text
			if waiting == "" {
				waiting = strings.Join(it.WaitsOn.dependencies(), "、")
			}
			reason += " · 等：" + waiting
		}
		if it.LastError != "" {
			reason += " · " + it.LastError
		}
		result = append(result, queueBottleneck{it, dependents, seconds, reason})
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.Item.Priority != b.Item.Priority {
			return a.Item.Priority < b.Item.Priority
		}
		if len(a.DependentIDs) != len(b.DependentIDs) {
			return len(a.DependentIDs) > len(b.DependentIDs)
		}
		if a.WaitSeconds != b.WaitSeconds {
			return a.WaitSeconds > b.WaitSeconds
		}
		return a.Item.Seq < b.Item.Seq
	})
	result = result[:min(len(result), f.limit)]
	for i := range result {
		result[i].Item = f.listItem(result[i].Item)
	}
	return result, nil
}

func queueDependents(id string, reverse map[string][]string) []string {
	seen := map[string]bool{id: true}
	stack := append([]string(nil), reverse[id]...)
	ids := make([]string, 0)
	for len(stack) > 0 {
		dep := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[dep] {
			continue
		}
		seen[dep] = true
		ids = append(ids, dep)
		stack = append(stack, reverse[dep]...)
	}
	sort.Strings(ids)
	return ids
}

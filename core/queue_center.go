package core

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	queueLaneLimit        = 20
	queueLaneReservedHigh = 4
	queueLaneNormalLimit  = queueLaneLimit - queueLaneReservedHigh
	queueTurnTimeout      = time.Hour
	queueIdleSilence      = 15 * time.Minute
	queueHardTurnTimeout  = 4 * time.Hour
	queueDispatchTimeout  = 5 * time.Minute
	queueWakeLimit        = 12
	queueWakeWindow       = time.Hour
	queueExecutorGrace    = 5 * time.Minute // 11-30 user: one slow poll must not fail running turns

	queueStatusQueued    = "待办"
	queueStatusRunning   = "进行中"
	queueStatusDone      = "完成"
	queueStatusCancelled = "取消"

	queueReportDone   = "done"
	queueReportFailed = "failed"

	queueResultDelivered = "交付"
	queueResultBlocked   = "阻塞"

	queueKindOrder      = "order"
	queueKindCompletion = "completion"
)

var queueZone = time.FixedZone("+08:00", 8*3600)

type queueSource struct {
	Instance   string `json:"instance"`
	Project    string `json:"project"`
	SessionKey string `json:"session_key"`
	Agent      string `json:"agent,omitempty"`
}

type queueVisible struct {
	PostToChat bool `json:"post_to_chat"`
	Mute       bool `json:"mute,omitempty"`
}

type queueEvent struct {
	At     time.Time `json:"at"`
	Status string    `json:"status"`
	Note   string    `json:"note,omitempty"`
}

type queueItem struct {
	WakeRotate         bool                 `json:"wake_rotate,omitempty"`
	Summary            string               `json:"summary,omitempty"`
	ID                 string               `json:"id"`
	IdempotencyKey     string               `json:"idempotency_key"`
	Kind               string               `json:"kind"`
	Instance           string               `json:"instance,omitempty"`
	Project            string               `json:"project,omitempty"`
	SessionKey         string               `json:"session_key,omitempty"`
	NewSession         bool                 `json:"new_session"`
	Preempt            bool                 `json:"preempt,omitempty"`
	Executor           *queueSource         `json:"executor"`
	PrimaryExecutor    *queueSource         `json:"primary_executor,omitempty"`
	FallbackExecutors  []queueSource        `json:"fallback_executors,omitempty"`
	FallbackIndex      int                  `json:"fallback_index,omitempty"`
	FallbackHistory    []queueFallbackEvent `json:"fallback_history,omitempty"`
	CronRetry          *cronRetryState      `json:"cron_retry,omitempty"`
	FallbackAlert      string               `json:"fallback_alert,omitempty"`
	Priority           string               `json:"priority"`
	Prompt             string               `json:"prompt"`
	Source             *queueSource         `json:"source,omitempty"`
	WakeSourceRotate   bool                 `json:"wake_source_rotate,omitempty"`
	WakeSourceOnFinish bool                 `json:"wake_source_on_finish"`
	Coalesce           bool                 `json:"coalesce,omitempty"`
	Visible            *queueVisible        `json:"visible,omitempty"`
	Title              string               `json:"title,omitempty"`
	Line               string               `json:"line,omitempty"`
	Board              string               `json:"board,omitempty"`
	BoardSnapshot      string               `json:"board_snapshot,omitempty"`
	Owner              string               `json:"owner,omitempty"`
	RegisteredBy       string               `json:"by,omitempty"`
	SourceRef          string               `json:"source_ref,omitempty"`
	Due                string               `json:"due,omitempty"`
	WaitsOn            *queueWaits          `json:"waits_on,omitempty"`
	WaitsSince         *time.Time           `json:"waits_since,omitempty"`
	Evidence           []string             `json:"evidence,omitempty"`
	LastError          string               `json:"last_error,omitempty"`
	Stalled            bool                 `json:"stalled,omitempty"`
	LastEventAt        *time.Time           `json:"last_event_at,omitempty"`
	Attempts           int                  `json:"attempts,omitempty"`
	RetryHeld          bool                 `json:"retry_held,omitempty"`
	StopRequestedAt    *time.Time           `json:"stop_requested_at,omitempty"`
	// A transport failure can be reported before the deadline; a rejected stale
	// request instead waits for a fresh event before it can be retried.
	StopFailed            bool                 `json:"stop_failed,omitempty"`
	StopRecheckAfter      *time.Time           `json:"stop_recheck_after,omitempty"`
	Result                string               `json:"result"`
	Follows               string               `json:"follows,omitempty"`
	ResolvedBy            string               `json:"resolved_by"`
	Status                string               `json:"state"`
	Reason                string               `json:"reason,omitempty"`
	Seq                   int64                `json:"seq"`
	Revision              uint64               `json:"revision"`
	CreatedAt             time.Time            `json:"created_at"`
	DispatchedAt          *time.Time           `json:"dispatched_at,omitempty"`
	StartedAt             *time.Time           `json:"started_at,omitempty"`
	ExecutionStartedAt    *time.Time           `json:"execution_started_at,omitempty"`
	RestartResumes        int                  `json:"restart_resumes,omitempty"`
	RestartPending        bool                 `json:"restart_pending,omitempty"`
	CheckRestart          bool                 `json:"check_restart,omitempty"`
	FinishedAt            *time.Time           `json:"finished_at,omitempty"`
	TurnID                string               `json:"turn_id,omitempty"`
	Attempt               string               `json:"attempt,omitempty"`
	Tail                  string               `json:"tail,omitempty"`
	ReplyMessageID        string               `json:"reply_message_id,omitempty"`
	WakeChain             string               `json:"wake_chain,omitempty"`
	History               []queueEvent         `json:"history,omitempty"`
	Steers                []queueSteerRecord   `json:"steers,omitempty"`
	Batch                 string               `json:"batch,omitempty"`
	TakeoverStopFailures  int                  `json:"takeover_stop_failures,omitempty"`
	TakeoverStopAccepted  bool                 `json:"takeover_stop_accepted,omitempty"`
	OrphanStop            *queueOrphanStop     `json:"orphan_stop,omitempty"`
	CancelStopPending     bool                 `json:"cancel_stop_pending,omitempty"`
	SupersededBy          string               `json:"superseded_by,omitempty"`
	PreemptedBy           string               `json:"preempted_by,omitempty"`
	PreemptStopAttempt    string               `json:"preempt_stop_attempt,omitempty"`
	PreemptStopTurnID     string               `json:"preempt_stop_turn_id,omitempty"`
	PreemptNext           bool                 `json:"preempt_next,omitempty"` // computed for board list responses
	PreemptTurnStartedAt  *time.Time           `json:"preempt_turn_started_at,omitempty"`
	PreemptAttempts       int                  `json:"preempt_attempts,omitempty"`
	PreemptAttemptedAt    *time.Time           `json:"preempt_attempted_at,omitempty"`
	ReadThrough           int                  `json:"read_through,omitempty"`
	AppendRetryFor        int                  `json:"append_retry_for,omitempty"`
	DispatchQueue         []queueBrief         `json:"dispatch_queue,omitempty"`
	DispatchAppendThrough int                  `json:"dispatch_append_through,omitempty"`
	DispatchBody          string               `json:"dispatch_body,omitempty"`
	CoalescedCompletions  []queueCompletionRef `json:"coalesced_completions,omitempty"`
	CronCoveredThrough    string               `json:"cron_covered_through,omitempty"`
	Stage                 string               `json:"stage,omitempty"`
	DocOnly               bool                 `json:"doc_only,omitempty"`
	SoloEvidence          *queueSoloEvidence   `json:"solo_evidence,omitempty"`
	LinearOrder           []string             `json:"linear_order,omitempty"`
	TrainID               string               `json:"train_id,omitempty"`
	RepoRef               *queueRepoRef        `json:"repo_ref,omitempty"`
}

// Keep the M2 response key available to existing clients while both keys
// expose the same four states.
func (it *queueItem) MarshalJSON() ([]byte, error) {
	type item queueItem
	return json.Marshal(struct {
		*item
		Status        string `json:"status"`
		DisplayStatus string `json:"display_status"`
	}{(*item)(it), it.Status, QueueDisplayStatus(it.Status, it.Executor != nil, it.LastError, it.Result, it.ResolvedBy)})
}

func (it *queueItem) lane() string {
	return it.Instance + "\x00" + it.Project + "\x00" + it.SessionKey
}

func (it *queueItem) note(at time.Time, status, note string) {
	it.History = append(it.History, queueEvent{At: at, Status: status, Note: note})
}

func (it *queueItem) clone() *queueItem {
	// All referenced values are treated as immutable. Copy the slices
	// that a state transition can append to.
	c := *it
	c.History = append([]queueEvent(nil), it.History...)
	c.Evidence = append([]string(nil), it.Evidence...)
	c.Steers = append([]queueSteerRecord(nil), it.Steers...)
	c.FallbackExecutors = append([]queueSource(nil), it.FallbackExecutors...)
	c.FallbackHistory = append([]queueFallbackEvent(nil), it.FallbackHistory...)
	c.WaitsOn = it.WaitsOn.clone()
	c.LinearOrder = append([]string(nil), it.LinearOrder...)
	c.SoloEvidence = it.SoloEvidence.clone()
	c.RepoRef = it.RepoRef.clone()
	return &c
}

func (it *queueItem) assign(executor *queueSource) {
	it.Executor = executor
	if executor != nil {
		it.Instance, it.Project, it.SessionKey = executor.Instance, executor.Project, executor.SessionKey
	}
}

type queueEnqueueRequest struct {
	IdempotencyKey     string             `json:"idempotency_key"`
	Instance           string             `json:"instance"`
	Project            string             `json:"project"`
	SessionKey         string             `json:"session_key"`
	Executor           *queueSource       `json:"executor"`
	FallbackExecutors  []queueSource      `json:"fallback_executors,omitempty"`
	NewSession         bool               `json:"new_session"`
	Preempt            bool               `json:"preempt,omitempty"`
	Priority           string             `json:"priority"`
	Prompt             string             `json:"prompt"`
	Source             *queueSource       `json:"source"`
	WakeSourceRotate   bool               `json:"wake_source_rotate,omitempty"`
	WakeSourceOnFinish bool               `json:"wake_source_on_finish"`
	Coalesce           bool               `json:"coalesce,omitempty"`
	Board              *queueBoard        `json:"board"`
	BoardSnapshot      string             `json:"board_snapshot,omitempty"`
	Visible            *queueVisible      `json:"visible"`
	Title              string             `json:"title"`
	Line               string             `json:"line"`
	Batch              string             `json:"batch"`
	Due                string             `json:"due"`
	Owner              string             `json:"owner"`
	RegisteredBy       string             `json:"by"`
	SourceRef          string             `json:"source_ref"`
	WaitsOn            *queueWaits        `json:"waits_on"`
	Evidence           []string           `json:"evidence"`
	Follows            string             `json:"follows"`
	Stage              string             `json:"stage,omitempty"`
	DocOnly            bool               `json:"doc_only,omitempty"`
	SoloEvidence       *queueSoloEvidence `json:"solo_evidence,omitempty"`
	LinearOrder        []string           `json:"linear_order,omitempty"`
	TrainID            string             `json:"train_id,omitempty"`
	RepoRef            *queueRepoRef      `json:"repo_ref,omitempty"`
}

type queueEnqueueResponse struct {
	ID            string `json:"id"`
	Status        string `json:"status"`
	Position      int    `json:"position"`
	Stalled       bool   `json:"stalled,omitempty"`
	Code          string `json:"code,omitempty"`
	Error         string `json:"error,omitempty"`
	FallbackAlert string `json:"fallback_alert,omitempty"`
}

func (r queueEnqueueResponse) MarshalJSON() ([]byte, error) {
	type response queueEnqueueResponse
	return json.Marshal(struct {
		response
		State string `json:"state"`
	}{response(r), r.Status})
}

// queueView is the center's latest knowledge of one instance's sessions.
// FetchedAt is when the request that produced Sessions was sent.
type queueView struct {
	Known, Reachable bool
	probeRejected    bool
	ProcessStartedAt time.Time
	FetchedAt        *time.Time
	Sessions         []queueSession
	UnreachableSince *time.Time
}

func (v queueView) session(project, key string) (queueSession, bool) {
	for _, row := range v.Sessions {
		if row.Project == project && row.SessionKey == key {
			return row, true
		}
	}
	return queueSession{}, false
}

type queueStartTurn func(context.Context, string, queueTurnRequest) (queueTurnReport, int, error)

// queueReportGone tells an executor that retrying a report cannot succeed.
type queueReportGone struct{ status int }

func (e queueReportGone) Error() string {
	return fmt.Sprintf("center refused report with HTTP %d", e.status)
}

type queueCenter struct {
	dir                                               string
	now                                               func() time.Time
	turnTimeout                                       time.Duration
	idleSilence                                       time.Duration
	hardTurnTimeout                                   time.Duration
	dispatchTimeout                                   time.Duration
	tick                                              time.Duration
	views                                             func() map[string]queueView
	cronRetry                                         cronRetryPolicy
	probeCron                                         func(context.Context, []queueSource) map[string]queueView
	cronProbes                                        map[string]context.CancelFunc
	cronWG                                            sync.WaitGroup
	cronRecoveredAt                                   time.Time
	probeInboundTarget                                func(*queueSource) (bool, error)
	rotateTarget                                      func(context.Context, queueSource, string, string) (RotationOperation, int, error)
	startTurn                                         queueStartTurn
	stopTurn                                          func(context.Context, string, queueStopRequest) error
	steerTurn                                         func(context.Context, string, queueSteerTurnRequest) (int, error)
	stopSession                                       func(context.Context, string, queueSessionStopRequest) error
	stallNotifyInstance                               string
	stallNotifySession                                string
	resumeAfterRestart                                bool
	disableAppend, disableQueueBrief, disableTakeover bool
	notifyRestartLimit                                func(queueSource, string)
	notifyFallback                                    func(queueSource, string) error
	sessionStalls                                     map[string]queueSessionStall
	stallAfter                                        time.Duration
	stopAfter                                         time.Duration
	halt                                              func(string) (bool, error)
	notify                                            func(sessionKey, text string)
	spawn                                             func(func())
	gitRunner                                         func(context.Context, string, ...string) (queueGitCmdResult, error)
	ghPRFetcher                                       func(context.Context, string, int) (queueGHPRInfo, error)
	allowedRepoRoots                                  []string
	kick                                              chan struct{}

	mu             sync.Mutex
	seq            int64
	items          map[string]*queueItem
	events         map[string][]queueItemEvent
	keys           map[string]string
	wakes          map[string][]time.Time
	inflight       map[string]bool
	takeoverStops  map[string]bool
	directPreempts map[string]queueDirectPreempt
}

func newQueueCenter(dir string) (*queueCenter, error) {
	c := &queueCenter{
		dir:             dir,
		cronRetry:       defaultCronRetry(),
		cronProbes:      make(map[string]context.CancelFunc),
		now:             func() time.Time { return time.Now().In(queueZone) },
		turnTimeout:     queueTurnTimeout,
		idleSilence:     queueIdleSilence,
		hardTurnTimeout: queueHardTurnTimeout,
		stallAfter:      queueDefaultStallAfter,
		stopAfter:       queueDefaultStopAfter,
		dispatchTimeout: queueDispatchTimeout,
		tick:            queuePollInterval,
		halt:            queueGroupHalted,
		notify:          func(string, string) {},
		spawn:           func(f func()) { go f() },
		kick:            make(chan struct{}, 1),
		items:           make(map[string]*queueItem),
		events:          make(map[string][]queueItemEvent),
		keys:            make(map[string]string),
		wakes:           make(map[string][]time.Time),
		inflight:        make(map[string]bool),
		sessionStalls:   make(map[string]queueSessionStall),
		directPreempts:  make(map[string]queueDirectPreempt),
	}
	if err := c.loadStore(); err != nil {
		return nil, fmt.Errorf("load queue store: %w", err)
	}
	return c, nil
}

func (c *queueCenter) signal() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func (c *queueCenter) lookup(id string) *queueItem {
	c.mu.Lock()
	defer c.mu.Unlock()
	if it := c.items[id]; it != nil {
		return it.clone()
	}
	return nil
}

func isHighQueuePriority(priority string) bool {
	return priority == "P0" || priority == "P1"
}

func queueLaneAdmits(lane []*queueItem, priority string) bool {
	if !isHighQueuePriority(priority) {
		return len(lane) < queueLaneNormalLimit
	}
	if len(lane) < queueLaneLimit {
		return true
	}
	// Generated completion receipts can exceed the lane limit. Keep room for
	// urgent work without allowing the receipts to raise the order cap.
	orders, high := 0, 0
	for _, pending := range lane {
		if pending.Kind != queueKindCompletion {
			orders++
		}
		if isHighQueuePriority(pending.Priority) {
			high++
		}
	}
	return orders < queueLaneLimit && high < queueLaneReservedHigh
}

func (c *queueCenter) laneOrderLocked(lane string) []*queueItem {
	var queued []*queueItem
	replacementPriority := make(map[string]string)
	for _, it := range c.items {
		if it.Status == queueStatusQueued && !it.RetryHeld && it.Executor != nil && it.lane() == lane {
			queued = append(queued, it)
			if id := c.preemptReplacementLocked(it); id != "" {
				priority := c.items[id].Priority
				if old := replacementPriority[id]; old != "" {
					priority = old
				}
				if it.Priority < priority {
					priority = it.Priority
				}
				replacementPriority[id] = priority
			}
		}
	}
	// Per-item keys form a strict ordering even with several replacements.
	sort.Slice(queued, func(i, j int) bool {
		a, b := queued[i], queued[j]
		inheritA, inheritB := replacementPriority[a.ID], replacementPriority[b.ID]
		priorityA, priorityB := a.Priority, b.Priority
		if inheritA != "" {
			priorityA = inheritA
		}
		if inheritB != "" {
			priorityB = inheritB
		}
		if priorityA != priorityB {
			return priorityA < priorityB
		}
		if (inheritA != "") != (inheritB != "") {
			return inheritA != ""
		}
		if a.Priority != b.Priority {
			return a.Priority < b.Priority
		}
		return a.Seq < b.Seq
	})
	return queued
}

func (c *queueCenter) positionLocked(it *queueItem) int {
	if it.Executor != nil && it.Status == queueStatusQueued {
		for i, q := range c.laneOrderLocked(it.lane()) {
			if q.ID == it.ID {
				return i + 1
			}
		}
	}
	return 0
}

func (c *queueCenter) enqueueResponseLocked(it *queueItem, views map[string]queueView) queueEnqueueResponse {
	res := queueEnqueueResponse{
		ID:            it.ID,
		Status:        it.Status,
		Position:      c.positionLocked(it),
		FallbackAlert: it.FallbackAlert,
	}
	if it.Executor == nil || it.Result == queueResultBlocked {
		res.Error = it.LastError
	}
	if it.Status == queueStatusQueued && it.Executor != nil && c.targetStalledLocked(it.Executor, views) {
		res.Stalled, res.Code = true, queueCodeStalled
	}
	return res
}

func (c *queueCenter) duplicateLocked(key string, views map[string]queueView) (queueEnqueueResponse, bool) {
	if it := c.items[c.keys[key]]; it != nil {
		return c.enqueueResponseLocked(it, views), true
	}
	return queueEnqueueResponse{}, false
}

func (c *queueCenter) prepareLocked(it *queueItem) {
	it.ID = "q_" + strings.ToLower(rand.Text()[:20])
	it.Seq, it.Status, it.CreatedAt = c.seq+1, queueStatusQueued, c.now()
	it.Priority = queuePriority(it.Priority)
	if it.WaitsOn != nil && !it.WaitsOn.empty() {
		it.WaitsSince = &it.CreatedAt
	}
	it.note(it.CreatedAt, queueStatusQueued, "")
}

func queueTargetValid(src *queueSource) bool {
	return src != nil && src.Instance != "" && src.Project != "" && src.SessionKey != ""
}

var errQueueSessionNotFound = errors.New("session not found")

func (c *queueCenter) checkEnqueueTarget(it *queueItem) (int, error) {
	code, err := c.checkTarget(it.Executor)
	if !errors.Is(err, errQueueSessionNotFound) || c.probeInboundTarget == nil ||
		(!strings.HasPrefix(it.IdempotencyKey, "bot:") && cronQueuePrefix(it.IdempotencyKey) == "") {
		return code, err
	}
	// The executor registers the bot or cron lane before enqueueing. Confirm against
	// its live session list if the center has not polled since registration.
	found, probeErr := c.probeInboundTarget(it.Executor)
	if probeErr != nil {
		return http.StatusServiceUnavailable, fmt.Errorf("inbound executor session lookup: %w", probeErr)
	}
	if found {
		return http.StatusOK, nil
	}
	return code, err
}

func (c *queueCenter) checkTarget(src *queueSource) (int, error) {
	halted, err := c.halt(src.SessionKey)
	if err != nil {
		return http.StatusServiceUnavailable, errors.New("cannot check group stop marker")
	}
	if halted {
		return http.StatusLocked, errors.New("group is stopped")
	}
	view, known := c.views()[src.Instance]
	switch {
	case !known || !view.Known:
		return http.StatusNotFound, errors.New("instance not found")
	case !view.Reachable && view.FetchedAt == nil:
		return http.StatusServiceUnavailable, errors.New("executor has never been reachable")
	case view.Reachable:
		if _, ok := view.session(src.Project, src.SessionKey); !ok {
			return http.StatusNotFound, errQueueSessionNotFound
		}
	}
	return http.StatusOK, nil
}

func (c *queueCenter) enqueue(req queueEnqueueRequest) (queueEnqueueResponse, int, error) {
	req.Prompt = strings.TrimRight(req.Prompt, " \t\r\n")
	if req.Executor == nil && (req.Instance != "" || req.Project != "" || req.SessionKey != "") {
		req.Executor = &queueSource{Instance: req.Instance, Project: req.Project, SessionKey: req.SessionKey}
	}
	it := &queueItem{
		IdempotencyKey: req.IdempotencyKey, Kind: queueKindOrder,
		NewSession: req.NewSession, Preempt: req.Preempt, Priority: queuePriority(req.Priority), Prompt: req.Prompt,
		Source: req.Source, WakeSourceRotate: req.WakeSourceRotate, WakeSourceOnFinish: req.WakeSourceOnFinish, Coalesce: req.Coalesce, Visible: req.Visible,
		Title: req.Title, Line: req.Line, Batch: strings.TrimSpace(req.Batch), Due: req.Due, Owner: req.Owner, RegisteredBy: req.RegisteredBy,
		SourceRef: req.SourceRef, WaitsOn: req.WaitsOn, Evidence: queueEvidence(nil, req.Evidence, ""),
		Follows: req.Follows, BoardSnapshot: req.BoardSnapshot,
		Stage: strings.TrimSpace(req.Stage), DocOnly: req.DocOnly,
		SoloEvidence:      req.SoloEvidence.normalize(),
		LinearOrder:       normalizeQueueIDList(req.LinearOrder),
		TrainID:           strings.TrimSpace(req.TrainID),
		RepoRef:           req.RepoRef.normalize(),
		FallbackExecutors: append([]queueSource(nil), req.FallbackExecutors...),
	}
	if queueStageRequiresEvidence(it.Stage) && it.SoloEvidence != nil && it.SoloEvidence.VerifiedAt == nil {
		now := c.now()
		it.SoloEvidence.VerifiedAt = &now
	}
	it.applyBoard(req.Board)
	if it.Batch == "" {
		it.Batch = queuePromptBatch(it.Prompt)
	}
	it.assign(req.Executor)
	if req.Preempt && req.Priority == "" {
		it.Priority = "P1"
	}
	switch {
	case req.IdempotencyKey == "":
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("idempotency_key is required")
	case strings.HasPrefix(req.IdempotencyKey, "cb:"):
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("idempotency keys starting with cb: are reserved")
	case !validQueuePriority(req.Priority):
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("priority must be P0, P1, P2 or P3")
	case it.Executor != nil && (!queueTargetValid(it.Executor) || strings.TrimSpace(it.Prompt) == ""):
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("executor instance, project, session_key and prompt are required")
	case it.Executor == nil && strings.TrimSpace(it.Title) == "":
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("unassigned items require a title")
	case req.Preempt && it.Executor == nil:
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("preempt requires an executor")
	case req.WakeSourceRotate && !req.WakeSourceOnFinish:
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("wake_source_rotate requires wake_source_on_finish")
	case req.Coalesce && req.WakeSourceOnFinish:
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("coalesce order cannot wake source on finish")
	case req.Coalesce && req.NewSession:
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("coalesce order cannot require new_session")
	case req.Coalesce && it.Stage != "":
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("coalesce order cannot be used with DAG stage items")
	case req.WakeSourceOnFinish && !queueTargetValid(req.Source):
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("wake_source_on_finish needs source instance, project and session_key")
	case it.RepoRef != nil && it.RepoRef.PRNumber < 0:
		return queueEnqueueResponse{}, http.StatusBadRequest, errors.New("repo_ref.pr_number must be >= 0")
	}
	if err := it.validateBoard(); err != nil {
		return queueEnqueueResponse{}, http.StatusBadRequest, err
	}
	if err := it.validateStageEvidence(); err != nil {
		return queueEnqueueResponse{}, http.StatusBadRequest, err
	}
	if err := validateQueueFallbackExecutors(it.Executor, it.FallbackExecutors); err != nil {
		return queueEnqueueResponse{}, http.StatusBadRequest, err
	}

	views := c.views()
	c.mu.Lock()
	dup, ok := c.duplicateLocked(req.IdempotencyKey, views)
	c.mu.Unlock()
	if ok {
		return dup, http.StatusOK, nil
	}
	var (
		fallbackSelectedIdx    int
		fallbackEvents         []queueFallbackEvent
		fallbackAllUnavailable bool
	)
	if it.Executor != nil {
		if it.hasFallback() {
			var code int
			var err error
			fallbackSelectedIdx, fallbackEvents, fallbackAllUnavailable, code, err = c.selectFallbackTarget(it, views, true)
			if err != nil {
				return queueEnqueueResponse{}, code, err
			}
		} else if code, err := c.checkEnqueueTarget(it); err != nil {
			return queueEnqueueResponse{}, code, err
		}
		if fallbackAllUnavailable && c.deferOfflineCron(it, views) {
			// Keep the assignment. Normal admission, minute coverage and the
			// second idempotency check still run before anything is published.
			fallbackAllUnavailable = false
		}
		if c.views != nil {
			views = c.views()
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if dup, ok := c.duplicateLocked(req.IdempotencyKey, views); ok {
		return dup, http.StatusOK, nil
	}
	if fallbackAllUnavailable {
		orig := *it.Executor
		it.PrimaryExecutor = &orig
		c.prepareLocked(it)
		it.FallbackHistory = fallbackEvents
		alert := formatFallbackExhaustedAlert(it, fallbackEvents)
		it.FallbackAlert = alert
		failed := c.failedItem(it, alert)
		if err := c.commitLocked("fallback exhausted at enqueue", failed); err != nil {
			slog.Error("queue fallback exhaustion not persisted", "error", err)
			return queueEnqueueResponse{}, http.StatusServiceUnavailable, errors.New("queue state not persisted")
		}
		slog.Error("queue cron fallback exhausted at enqueue", "item_id", failed.ID, "alert", alert)
		c.emitFallbackAlertLocked(failed, alert, nil, failed.Visible != nil && failed.Visible.Mute)
		return c.enqueueResponseLocked(failed, views), http.StatusCreated, nil
	}
	var enqueueSwitchAlert string
	var orphanChange *queueItem
	var enqueueSwitchTarget queueSource
	if it.hasFallback() && fallbackSelectedIdx > 0 {
		origLane := it.lane()
		orig := *it.Executor
		it.PrimaryExecutor = &orig
		target := it.FallbackExecutors[fallbackSelectedIdx-1]
		it.assign(&target)
		if it.lane() != origLane {
			it.clearDirectPreempt()
		}
		it.FallbackIndex = fallbackSelectedIdx
		it.FallbackHistory = fallbackEvents
		enqueueSwitchTarget = target
	}
	if it.Executor != nil {
		lane := c.laneOrderLocked(it.lane())
		if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" {
			if reused, err := c.reuseCronLocked(it, lane, prefix); err != nil {
				slog.Error("cron: queue deduplication not persisted", "error", err)
				return queueEnqueueResponse{}, http.StatusServiceUnavailable, errors.New("queue state not persisted")
			} else if reused != nil {
				return c.enqueueResponseLocked(reused, views), http.StatusOK, nil
			}
		} else if it.NewSession {
			var why string
			why, orphanChange = c.sideAdmissionLocked(it.Executor, views, "")
			if why != "" {
				return queueEnqueueResponse{}, http.StatusConflict, fmt.Errorf("%w (%s)", errQueueSessionBusy, why)
			}
		}
		if !queueLaneAdmits(lane, it.Priority) {
			return queueEnqueueResponse{}, http.StatusTooManyRequests, errors.New("session queue is full")
		}
	}
	c.prepareLocked(it)
	if it.waitingForProbe() {
		it.note(it.CreatedAt, it.Status, "cron: executors unreachable, awaiting fresh probe")
	}
	if it.hasFallback() && fallbackSelectedIdx > 0 {
		orig := *it.PrimaryExecutor
		firstEv := it.FallbackHistory[0]
		enqueueSwitchAlert = formatFallbackSwitchHistoryAlert(it, it.FallbackHistory, enqueueSwitchTarget)
		it.FallbackAlert = enqueueSwitchAlert
		it.note(c.now(), queueStatusQueued, fmt.Sprintf("fallback %s -> %s (%s)", queueTargetLabel(orig), queueTargetLabel(enqueueSwitchTarget), firstEv.Reason))
	}
	if err := c.validateWaitsLocked(it.ID, it.WaitsOn); err != nil {
		return queueEnqueueResponse{}, http.StatusBadRequest, err
	}
	if err := c.validateLinearOrderLocked(it.ID, it.WaitsOn, it.LinearOrder); err != nil {
		return queueEnqueueResponse{}, http.StatusBadRequest, err
	}
	if err := c.validateStageOrderLocked(it); err != nil {
		return queueEnqueueResponse{}, http.StatusBadRequest, err
	}
	if it.Preempt {
		it.note(it.CreatedAt, it.Status, "direct turn preempt requested")
		if c.dependenciesDoneLocked(it.WaitsOn) {
			view := views[it.Instance]
			if row, found := view.session(it.Project, it.SessionKey); view.Reachable && found &&
				row.State == "busy" && row.ItemID == "" && isPreemptibleDirectTurnSource(row.TurnSource) &&
				row.TurnStartedAt != nil && !row.TurnStartedAt.IsZero() {
				// A different turn may own this lane by the first scheduling pass.
				it.PreemptTurnStartedAt = row.TurnStartedAt
				it.note(it.CreatedAt, it.Status, "direct turn preempt targeted "+row.TurnStartedAt.Format(time.RFC3339Nano))
			}
		}
	}
	changes := []*queueItem{it}
	if it.Follows != "" {
		prev := c.items[it.Follows]
		if prev == nil {
			return queueEnqueueResponse{}, http.StatusNotFound, errors.New("followed item not found")
		}
		if prev.Status != queueStatusDone || prev.Result != queueResultBlocked || prev.ResolvedBy != "" {
			return queueEnqueueResponse{}, http.StatusConflict, errors.New("follows requires an unresolved completed blocker")
		}
		prev = prev.clone()
		prev.ResolvedBy = it.ID
		prev.note(c.now(), prev.Status, "resolved by "+it.ID)
		changes = append(changes, prev)
	}
	var wakes []queuePendingWake
	if it.Stage != "" || it.Follows != "" {
		prevByID := make(map[string]*queueItem, len(changes))
		for _, ch := range changes {
			if prev := c.items[ch.ID]; prev != nil {
				prevByID[ch.ID] = prev
			}
		}
		wakes = c.queueDAGEffectsLocked(prevByID, changes, wakes, views)
	}
	if orphanChange != nil {
		changes = append(changes, orphanChange)
	}
	var err error
	if len(wakes) > 0 {
		err = c.commitWakesLocked("enqueued", changes, wakes)
	} else {
		err = c.commitLocked("enqueued", changes...)
	}
	if err != nil {
		slog.Error("queue enqueue not persisted", "error", err)
		return queueEnqueueResponse{}, http.StatusServiceUnavailable, errors.New("queue state not persisted")
	}
	if enqueueSwitchAlert != "" {
		slog.Warn("queue cron fallback switched at enqueue",
			"item_id", it.ID,
			"from", queueTargetLabel(*it.PrimaryExecutor),
			"to", queueTargetLabel(enqueueSwitchTarget),
			"alert", enqueueSwitchAlert,
		)
		c.emitFallbackAlertLocked(it, enqueueSwitchAlert, []queueSource{enqueueSwitchTarget}, it.Visible != nil && it.Visible.Mute)
	}
	c.signal()
	return c.enqueueResponseLocked(it, views), http.StatusCreated, nil
}

func pruneQueueWakes(times []time.Time, now time.Time) []time.Time {
	kept := times[:0:0]
	for _, at := range times {
		if now.Sub(at) < queueWakeWindow {
			kept = append(kept, at)
		}
	}
	return kept
}

type queuePendingWake struct {
	receipt *queueItem
	session string
	notice  string
}

func (c *queueCenter) prepareWakeLocked(it *queueItem, src *queueSource, suffix string, pending []queuePendingWake) queuePendingWake {
	if it.Kind == queueKindCompletion || !queueTargetValid(src) {
		return queuePendingWake{}
	}
	wake := c.prepareCustomWakeLocked(it, src, "cb:"+it.ID+suffix, queueCompletionPrompt(it), pending)
	if wake.receipt != nil && it.WakeSourceOnFinish && it.WakeSourceRotate {
		wake.receipt.WakeRotate = true
	}
	return wake
}

func (c *queueCenter) prepareCustomWakeLocked(it *queueItem, src *queueSource, key, prompt string, pending []queuePendingWake) queuePendingWake {
	if it == nil || it.Kind == queueKindCompletion || !queueTargetValid(src) {
		return queuePendingWake{}
	}
	if _, dup := c.keys[key]; dup {
		return queuePendingWake{}
	}
	for _, wake := range pending {
		if wake.receipt != nil && wake.receipt.IdempotencyKey == key {
			return queuePendingWake{}
		}
	}
	chain := src.Instance + "\x00" + src.Project + "\x00" + src.SessionKey + "\x00>" + it.lane()
	now := c.now()
	count := len(pruneQueueWakes(c.wakes[chain], now))
	for _, wake := range pending {
		if wake.receipt != nil && wake.receipt.WakeChain == chain {
			count++
		}
	}
	if count >= queueWakeLimit {
		if c.items[it.ID] != it {
			it.note(now, it.Status, "wake_suppressed")
		}
		return queuePendingWake{session: src.SessionKey, notice: fmt.Sprintf(
			"【队列回执暂停】令 %s 已到 %s，本派令链 1 小时内已叫醒 %d 次。详情：GET /v1/queue/items/%s",
			it.ID, it.Status, queueWakeLimit, it.ID)}
	}
	receipt := &queueItem{IdempotencyKey: key, Kind: queueKindCompletion,
		Priority: "P2", Prompt: prompt, WakeChain: chain}
	receipt.assign(src)
	c.prepareLocked(receipt)
	return queuePendingWake{receipt: receipt}
}

// Persist the outcome and its receipts together so replay cannot lose or
// duplicate a wake.
func (c *queueCenter) commitWakesLocked(note string, changes []*queueItem, wakes []queuePendingWake) error {
	seq := c.seq
	for _, ch := range changes {
		if ch != nil && ch.Seq > seq {
			seq = ch.Seq
		}
	}
	for _, wake := range wakes {
		if wake.receipt != nil {
			seq++
			wake.receipt.Seq = seq
			changes = append(changes, wake.receipt)
		}
	}
	if err := c.commitLocked(note, changes...); err != nil {
		return err
	}
	for _, wake := range wakes {
		if cb := wake.receipt; cb != nil {
			c.wakes[cb.WakeChain] = append(pruneQueueWakes(c.wakes[cb.WakeChain], cb.CreatedAt), cb.CreatedAt)
		}
		if wake.notice != "" {
			c.spawn(func() { c.notify(wake.session, wake.notice) })
		}
	}
	c.signal()
	return nil
}

func (c *queueCenter) finishLocked(it *queueItem, note string) error {
	return c.finishWakeWithViewsLocked(it, note, "", false, nil)
}

// finishWakeLocked commits a terminal state. keySuffix separates a second
// receipt for the same attempt; force wakes the source regardless of
// WakeSourceOnFinish (late finish, done with a warning).
func (c *queueCenter) finishWakeLocked(it *queueItem, note, keySuffix string, force bool) error {
	return c.finishWakeWithViewsLocked(it, note, keySuffix, force, nil)
}

func (c *queueCenter) finishWakeWithViewsLocked(it *queueItem, note, keySuffix string, force bool, views map[string]queueView) error {
	var wakes []queuePendingWake
	soloGateReverted := it.Stage != "" && it.Status == queueStatusQueued && strings.HasPrefix(it.Reason, "solo_verified gate:")
	if force || it.Result == queueResultBlocked || (it.Status == queueStatusQueued && it.LastError != "") ||
		(it.Result == queueResultDelivered && it.WakeSourceOnFinish) ||
		soloGateReverted {
		suffix := ""
		if it.Attempt != "" {
			suffix = ":" + it.Attempt
		}
		if soloGateReverted {
			suffix = fmt.Sprintf("%s:solo_gate:%d", suffix, it.Revision)
		}
		wakes = append(wakes, c.prepareWakeLocked(it, it.Source, suffix+keySuffix, nil))
	}
	changes := c.finishCoalescedLocked(it, []*queueItem{it})
	prevByID := make(map[string]*queueItem, len(changes))
	for _, ch := range changes {
		if prev := c.items[ch.ID]; prev != nil {
			prevByID[ch.ID] = prev
		}
	}
	wakes = c.queueDAGEffectsLocked(prevByID, changes, wakes, views)
	return c.commitWakesLocked(note, changes, wakes)
}

func queueCompletionPrompt(it *queueItem) string {
	var b strings.Builder
	fmt.Fprintf(&b, "【队列回执】令 %s（%s）：%s", it.ID, it.IdempotencyKey, it.Status)
	if it.Result != "" {
		fmt.Fprintf(&b, " / %s", it.Result)
	}
	if it.LastError != "" {
		fmt.Fprintf(&b, "，原因 %s", it.LastError)
	} else if strings.HasPrefix(it.Reason, "solo_verified gate:") {
		fmt.Fprintf(&b, "，原因 %s", it.Reason)
	}
	b.WriteString("。\n")
	if strings.HasPrefix(it.LastError, "lost-finish") {
		b.WriteString("注意：这是队列与执行端失联超时的判定，执行端可能仍在跑这一轮。先看目标会话是否还在忙，在忙就不要重派；它结束时队列会照收结果并再发一条完成回执。\n")
	}
	fmt.Fprintf(&b, "目标：%s / %s / %s\n", it.Instance, it.Project, it.SessionKey)
	if it.ReadThrough > 0 {
		fmt.Fprintf(&b, "追加已读至第 %d 条。\n", it.ReadThrough)
	}
	if it.SupersededBy != "" {
		fmt.Fprintf(&b, "取代来源：%s。原因：%s。撤销入口 POST /v1/queue/items/%s/restore。\n", it.SupersededBy, it.Reason, it.ID)
	}
	if it.Line != "" || it.Title != "" {
		fmt.Fprintf(&b, "看板：%s / %s\n", it.Line, it.Title)
	}
	if it.Result == queueResultBlocked && it.WaitsOn != nil {
		fmt.Fprintf(&b, "等待：%s\n", it.WaitsOn.Text)
	}
	if n := len(it.Evidence); n > 0 && strings.HasPrefix(it.Evidence[n-1], "警告：") {
		fmt.Fprintf(&b, "%s（回复可能没有发进群，先核对群里是否有这条回复）\n", it.Evidence[n-1])
	}
	if it.Tail != "" {
		fmt.Fprintf(&b, "回复末段：\n%s\n", it.Tail)
	}
	fmt.Fprintf(&b, "详情：GET /v1/queue/items/%s", it.ID)
	return b.String()
}

// lateAfterLostFinish reports whether a done report belongs to the attempt that
// the center already gave up on as lost. The executor was only slow or
// unreachable for a while; the turn really finished, so its result counts.
func lateAfterLostFinish(it *queueItem, body queueTurnReport) bool {
	return it.Status == queueStatusQueued && strings.HasPrefix(it.LastError, "lost-finish") &&
		(it.Executor == nil || it.RestartPending) &&
		body.Attempt != "" && body.Attempt == it.Attempt && (it.TurnID == "" || body.TurnID == "" || body.TurnID == it.TurnID)
}

func (c *queueCenter) acceptLateDoneLocked(it *queueItem, body queueTurnReport, views map[string]queueView) (int, error) {
	next := c.doneItem(it, body, "迟到的完成报告（先前误判 "+it.LastError+"）：")
	if next.Status == queueStatusDone {
		next.Executor = &queueSource{Instance: it.Instance, Project: it.Project, SessionKey: it.SessionKey}
	}
	next.note(c.now(), next.Status, "late finish after "+it.LastError)
	// The lost-finish receipt promised a second one, so wake unconditionally.
	if err := c.finishWakeWithViewsLocked(next, "late finished", ":late", true, views); err != nil {
		slog.Error("queue late report not persisted", "item_id", it.ID, "error", err)
		return http.StatusServiceUnavailable, errors.New("report not persisted")
	}
	return http.StatusOK, nil
}

// doneItem builds the done (or blocked) state from an executor report.
// For DAG items that have not yet met the Solo-Verified evidence gate, the turn
// completes without prematurely transitioning Status to 完成 or locking out
// subsequent stage progression.
func (c *queueCenter) doneItem(it *queueItem, body queueTurnReport, evidencePrefix string) *queueItem {
	next, now := it.clone(), c.now()
	next.Status, next.Result, next.FinishedAt = queueStatusDone, queueResultDelivered, &now
	if body.TurnID != "" {
		next.TurnID = body.TurnID
	}
	next.LastError, next.Reason = "", ""
	next.CheckRestart, next.RestartPending = false, false
	next.clearStall()
	next.Tail, next.ReplyMessageID = finalReplyTail(body.Tail), body.ReplyMessageID
	origWaits, origWaitsSince := next.WaitsOn.clone(), next.WaitsSince
	next.WaitsOn, next.WaitsSince = nil, nil
	blockedReply := false
	blockedText := ""
	if waiting, blocked := strings.CutPrefix(body.FirstLine, "【阻塞】"); blocked {
		blockedReply = true
		blockedText = strings.TrimSpace(waiting)
		next.Result, next.WaitsOn, next.WaitsSince = queueResultBlocked, &queueWaits{Text: blockedText}, &now
	} else if next.Stage != "" && origWaits != nil && len(origWaits.IDs) > 0 {
		// Preserve structural HardDep edges (WaitsOn.IDs) across turn completion on DAG items.
		next.WaitsOn = &queueWaits{IDs: append([]string(nil), origWaits.IDs...)}
	}
	next.Evidence = append(next.Evidence, evidencePrefix+next.Tail)
	if w := strings.TrimSpace(body.Reason); w != "" {
		next.CoalescedCompletions = nil
		if w == queueReasonToolStepLimit {
			next.Reason = w
		} else {
			next.Evidence = append(next.Evidence, "警告："+w)
		}
	}
	if next.Stage != "" {
		evErr := next.validateStageEvidence()
		ordErr := c.validateStageOrderLocked(next)
		if evErr != nil || ordErr != nil {
			// Turn finished, but DAG item either has not yet met the Solo-Verified evidence gate
			// or committing the reply (e.g. 【阻塞】 on an aligned/merged item) would violate
			// stage ordering invariants. Revert to queued without corrupting DAG invariants.
			next.Status = queueStatusQueued
			next.DispatchedAt, next.StartedAt, next.ExecutionStartedAt, next.FinishedAt = nil, nil, nil, nil
			next.Executor = nil
			next.TurnID = ""
			priorReason := next.Reason
			if ordErr != nil {
				next.Result = ""
				next.WaitsOn = origWaits.clone()
				next.WaitsSince = origWaitsSince
				if blockedReply {
					next.RetryHeld = true
					if blockedText != "" {
						next.LastError = "【阻塞】" + blockedText
					} else {
						next.LastError = "【阻塞】"
					}
				}
				next.Reason = "solo_verified gate: " + ordErr.Error()
			} else {
				if !blockedReply {
					next.Result = ""
					next.WaitsOn = origWaits.clone()
					next.WaitsSince = origWaitsSince
				}
				next.Reason = "solo_verified gate: turn finished at stage " + next.Stage + "; awaiting solo_verified evidence"
			}
			if priorReason != "" {
				next.Reason += " (" + priorReason + ")"
			}
			next.note(now, next.Status, next.Reason)
		}
	}
	return next
}

func (c *queueCenter) markStartedLocked(it *queueItem, turnID string, started time.Time) error {
	next, now := it.clone(), c.now()
	if next.StartedAt == nil {
		next.StartedAt = &now
	}
	if !started.IsZero() {
		next.ExecutionStartedAt = &started
	}
	next.TurnID = turnID
	next.note(now, queueStatusRunning, "started "+turnID)
	return c.commitLocked("started", next)
}

// hasDispatchedTurn reports whether the item currently owns an executor-dispatched turn.
// Manually tracked board cards (Executor == nil) never own an active executor turn, even
// if legacy WAL records retained a stale DispatchedAt from an earlier failed attempt.
func (it *queueItem) hasDispatchedTurn() bool {
	return it.Status == queueStatusRunning && it.Executor != nil && it.DispatchedAt != nil
}

// sideAdmissionLocked returns a conflict reason or an optional orphan change
// to journal atomically with the new side order. Validation has no side effects.
func (c *queueCenter) sideAdmissionLocked(target *queueSource, views map[string]queueView, excludeID string) (string, *queueItem) {
	if target == nil {
		return "", nil
	}
	lane := target.Instance + "\x00" + target.Project + "\x00" + target.SessionKey
	if c.directPreempts[lane].inFlight {
		return "direct turn preempt in progress", nil
	}
	now := c.now()
	view := views[target.Instance]
	row, _ := view.session(target.Project, target.SessionKey)
	orphan := c.items[row.ItemID]
	recoverable := orphan != nil && orphan.ID != excludeID && orphan.lane() == lane
	if recoverable {
		_, recoverable = c.orphanCandidate(orphan, view, now)
	}
	for _, other := range c.items {
		if other.ID == excludeID || other.lane() != lane {
			continue
		}
		if recoverable && other == orphan && !c.inflight[other.ID] {
			continue
		}
		if other.OrphanStop != nil || c.inflight[other.ID] || c.takeoverStops[other.ID] {
			return "turn start/stop in progress for " + other.ID, nil
		}
		if other.CancelStopPending && takeoverStopNeeded(other) {
			return "cancelling item " + other.ID, nil
		}
		if other.hasDispatchedTurn() {
			if stale := c.staleDispatchedTurnReasonLocked(other, view, now); stale != "" {
				return "stale running item " + other.ID + " (" + stale + ")", nil
			}
			return "running item " + other.ID, nil
		}
		if other.NewSession && c.queueItemDispatchableLocked(other) {
			return "queued new_session item " + other.ID, nil
		}
	}
	if views != nil && !view.Reachable {
		if !view.Known {
			return "executor unknown; cannot verify session is idle", nil
		}
		return "executor unreachable; cannot verify session is idle", nil
	}
	if recoverable {
		if orphan.OrphanStop == nil {
			return "", orphan.withOrphanStop(row, now)
		}
		return "", nil
	}
	if view.Reachable {
		if row, ok := view.session(target.Project, target.SessionKey); ok && row.State != "idle" {
			if row.ItemID != "" {
				return fmt.Sprintf("executor session %s (item %s)", row.State, row.ItemID), nil
			}
			if row.TurnSource != "" {
				return fmt.Sprintf("executor session %s (%s)", row.State, row.TurnSource), nil
			}
			return "executor session " + row.State, nil
		}
	}
	return "", nil
}

func (c *queueCenter) failedItem(it *queueItem, reason string) *queueItem {
	next := it.clone()
	next.Status, next.LastError, next.Reason = queueStatusQueued, reason, ""
	next.CoalescedCompletions = nil
	next.Executor, next.DispatchedAt, next.FinishedAt = nil, nil, nil
	next.CheckRestart, next.RestartPending = false, false
	next.clearStall()
	next.note(c.now(), next.Status, reason)
	return next
}

// The executor still reports done/failed on the M2 wire.
func (c *queueCenter) report(itemID, event string, body queueTurnReport) (int, error) {
	if event != "started" && event != "finished" {
		return http.StatusNotFound, errors.New("unknown report")
	}
	reportedFailure := event == "finished" && body.Status == queueReportFailed
	if event == "finished" {
		if body.Status != queueReportDone && body.Status != queueReportFailed {
			return http.StatusBadRequest, errors.New("status must be done or failed")
		}
		// Never run standalone quota heuristics on the truncated 300-rune body.Tail;
		// only check empty-response completeness here.
		body.Status, body.Reason = queueFinishStatusCenter(body.Status, body.Reason, body.Tail)
	}
	var views map[string]queueView
	if event == "finished" && c.views != nil {
		views = c.views()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	it := c.items[itemID]
	if it == nil {
		return http.StatusNotFound, errors.New("item not found")
	}
	lateOrphan := false
	if c.orphanProtected(it) && event == "finished" && it.TurnID != "" &&
		(body.Attempt != it.Attempt || body.TurnID != it.TurnID) {
		return http.StatusOK, nil
	}
	// The report channel can recover before polling does. An explicit
	// failure from the same execution confirms exit even without a stop.
	// Empty done and legacy reports lack evidence for this transition.
	confirmedFailure := reportedFailure && detachedTurn(it) && body.Attempt == it.Attempt && body.TurnID == it.TurnID &&
		it.ExecutionStartedAt != nil && !body.StartedAt.IsZero() && body.StartedAt.Equal(*it.ExecutionStartedAt)
	if it.OrphanStop != nil || confirmedFailure {
		if event != "finished" {
			return http.StatusOK, nil
		}
		it = it.clone()
		it.OrphanStop = nil
		// A detached timeout under conditional recovery has a verified
		// tuple. Do not discard its exact successful receipt.
		lateOrphan = body.Status == queueReportDone && detachedTurn(it) && !it.RestartPending
		if !it.hasDispatchedTurn() && !lateOrphan {
			it.TurnID = ""
			it.CheckRestart = false
			if it.Status == queueStatusQueued {
				// Retire eligibility for legacy (attempt-only) late reports.
				it.Attempt = ""
			}
			if err := c.commitLocked("orphan turn finished", it); err != nil {
				return http.StatusServiceUnavailable, err
			}
			c.signal()
			return http.StatusOK, nil
		}
	}
	if it.Status == queueStatusCancelled {
		if err := c.reconcileCancelledTurnLocked(it, event, body); err != nil {
			return http.StatusServiceUnavailable, err
		}
		return http.StatusOK, nil
	}
	if event == "finished" && body.Status == queueReportDone && (lateOrphan || lateAfterLostFinish(it, body)) {
		if body.QueueReceipt == nil && it.appendCount() == 0 {
			return c.acceptLateDoneLocked(it, body, views)
		}
		if err := c.finishQueueTurnLocked(it, body, true, views); err != nil {
			return http.StatusServiceUnavailable, err
		}
		return http.StatusOK, nil
	}
	if (body.Attempt != "" && body.Attempt != it.Attempt) ||
		(it.TurnID != "" && body.TurnID != "" && body.TurnID != it.TurnID) ||
		!it.hasDispatchedTurn() {
		// The turn may report late or retry an already-committed outcome.
		return http.StatusOK, nil
	}
	var err error
	switch {
	case event == "finished" && body.Status == queueReportFailed && body.Reason == queueReasonManualStop:
		if body.Attempt != "" && body.Attempt == it.Attempt && body.TurnID != "" {
			next := it.clone()
			next.TurnID = body.TurnID
			const reason = "manual /stop"
			note := c.markCancelled(next, reason)
			next.Evidence = queueEvidence(next.Evidence, nil, reason)
			err = c.cancelDependenciesLocked(next, note, views)
		}
	// A matching terminal failure confirms the turn ended, even when
	// stopping the agent process raced with another interruption.
	case event == "finished" && body.Status == queueReportFailed && it.StopRequestedAt != nil && !c.orphanProtected(it) &&
		body.Attempt == it.Attempt && body.Attempt != "" && body.TurnID == it.TurnID && body.TurnID != "":
		err = c.completeAutoStopLocked(it, views)
	case event == "started":
		if it.StartedAt == nil || (it.TurnID == "" && body.TurnID != "") {
			err = c.markStartedLocked(it, body.TurnID, body.StartedAt)
		}
	case body.Status == queueReportFailed:
		reason := strings.TrimSpace(body.Reason)
		if reason == "" {
			reason = "executor_failed"
		}
		if it.hasFallback() {
			var handled bool
			handled, err = c.failOrFallbackLocked(it, views, reason, firstNonEmpty(body.Tail, reason), body.Tail, body.ReplyMessageID)
			if handled {
				break
			}
		}
		// Unlike a timeout, an acknowledged failure ends ownership even
		// if this executor disappears before the next poll. Retain the
		// attempt for wake deduplication, never a live turn identity.
		if strings.HasPrefix(reason, "lost-finish") {
			reason = "executor_failed: " + reason
		}
		next := c.failedItem(it, reason)
		next.TurnID = ""
		next.Tail, next.ReplyMessageID = finalReplyTail(body.Tail), body.ReplyMessageID
		err = c.finishLocked(next, reason)
	default:
		err = c.finishQueueTurnLocked(it, body, false, views)
	}
	if err != nil {
		slog.Error("queue report not persisted", "item_id", itemID, "event", event, "error", err)
		return http.StatusServiceUnavailable, errors.New("report not persisted")
	}
	return http.StatusOK, nil
}

// queueItemDispatchableLocked reports whether an assigned queued item can
// advance once its executor slot is idle. Lane reachability and stop markers
// are checked separately by callers.
func (c *queueCenter) queueItemDispatchableLocked(it *queueItem) bool {
	return !it.waitingForProbe() && c.queueItemPendingLocked(it)
}

func (c *queueCenter) queueItemPendingLocked(it *queueItem) bool {
	return it.Status == queueStatusQueued && it.Executor != nil && !it.RetryHeld && c.dependenciesDoneLocked(it.WaitsOn)
}

// Both ordinary dispatch and recovery on behalf of a queued side order
// must respect the same dependencies, cron exclusion and primary halt.
func (c *queueCenter) canDispatchLocked(it *queueItem, busyCronPrefix map[string]bool) bool {
	if !c.queueItemDispatchableLocked(it) {
		return false
	}
	if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" && busyCronPrefix[prefix] {
		return false
	}
	if it.hasFallback() {
		halted, err := c.isItemGroupHalted(it)
		return err == nil && !halted
	}
	return true
}

// step runs timeouts and lost-finish checks before dispatching the first
// eligible item in each lane.
func (c *queueCenter) step(ctx context.Context) {
	snapshotStart := time.Now()
	views := c.views()
	var launch, stops, orphans []*queueItem
	var probes []func()
	type claimedStop struct {
		instance string
		request  queueStopRequest
	}
	var takeovers []claimedStop
	var directStops []queueSessionStop
	preempting := make(map[string]bool)
	c.mu.Lock()
	// A recovery committed after snapshotStart has already signalled a
	// fresh step. This one might still see the pre-probe offline snapshot.
	if ctx.Err() != nil || c.cronRecoveredAt.After(snapshotStart) {
		c.mu.Unlock()
		return
	}
	now := c.now()
	items := make([]*queueItem, 0, len(c.items))
	for _, it := range c.items {
		items = append(items, it)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Seq < items[j].Seq })
	c.pruneDirectPreemptsLocked(views)
	busy := make(map[string]bool)
	busyCronPrefix := make(map[string]bool)
	for _, it := range items {
		if it.waitingForProbe() && c.queueItemPendingLocked(it) {
			if probe := c.claimCronProbeLocked(ctx, it, now); probe != nil {
				probes = append(probes, probe)
			}
		}
		view := views[it.Instance]
		if it.OrphanStop != nil {
			busy[it.lane()] = true
			if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" {
				busyCronPrefix[prefix] = true
			}
			if c.reconcileOrphanLocked(it, view, views, now) {
				orphans = append(orphans, it)
			}
			continue
		}
		if views != nil {
			it = c.reconcileCancelledStopViewLocked(it, view, now)
		}
		if active := c.takeoverStopFromViewLocked(it, view); active != nil {
			if req, ok := c.claimTakeoverStopLocked(active); ok {
				takeovers = append(takeovers, claimedStop{active.Instance, req})
			}
		}
		if it.CancelStopPending && takeoverStopNeeded(it) ||
			it.PreemptStopAttempt != "" && (c.inflight[it.ID] || c.takeoverStops[it.ID]) {
			// Cancellation keeps the lane reserved between stop attempts, even
			// when no RPC is in flight and the cached view still looks idle.
			busy[it.lane()] = true
			if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" {
				busyCronPrefix[prefix] = true
			}
		}
		if it.CheckRestart {
			c.checkRestartAfterDisconnectLocked(it, view)
			it = c.items[it.ID]
		}
		if !it.hasDispatchedTurn() {
			c.observeDetachedExitLocked(it, view, now)
			continue
		}
		if c.checkRunningLocked(it, view, views, now) {
			if c.items[it.ID].hasDispatchedTurn() {
				busy[it.lane()] = true
				if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" {
					busyCronPrefix[prefix] = true
				}
			}
			continue
		}
		if c.updateStallLocked(it, views, now) {
			stops = append(stops, c.items[it.ID])
		}
		busy[it.lane()] = true
		if prefix := cronQueuePrefix(it.IdempotencyKey); prefix != "" {
			busyCronPrefix[prefix] = true
		}
		if it.StartedAt == nil && !c.inflight[it.ID] {
			if !view.Reachable {
				continue
			}
			if row, ok := view.session(it.Project, it.SessionKey); ok && row.ItemID == it.ID {
				started := time.Time{}
				if row.TurnStartedAt != nil {
					started = *row.TurnStartedAt
				}
				if err := c.markStartedLocked(it, row.TurnID, started); err != nil {
					slog.Error("queue start reconciliation not persisted", "item_id", it.ID, "error", err)
				}
				continue
			}
			launch = append(launch, it)
		}
	}
	for _, it := range items {
		if it.Status != queueStatusQueued || it.Executor == nil || busy[it.lane()] {
			continue
		}
		lane := it.lane()
		busy[lane] = true
		if halted, err := c.halt(it.SessionKey); err != nil || halted {
			continue
		}
		view := views[it.Instance]
		if !view.Reachable {
			if view.uninitialized() {
				continue
			}
			for _, head := range c.laneOrderLocked(lane) {
				if !c.queueItemDispatchableLocked(head) || !head.hasFallback() {
					continue
				}
				if prefix := cronQueuePrefix(head.IdempotencyKey); prefix != "" && busyCronPrefix[prefix] {
					continue
				}
				if halted, err := c.isItemGroupHalted(head); err != nil || halted {
					continue
				}
				if _, err := c.failOrFallbackLocked(head, views, queueReasonExecutorUnavail, "executor unreachable", "", ""); err != nil {
					slog.Error("queue fallback on unreachable lane not persisted", "item_id", head.ID, "error", err)
				}
			}
			continue
		}
		if row, ok := view.session(it.Project, it.SessionKey); ok && row.State != "idle" {
			// Cron, replay and fallback may put a side order in the lane
			// without passing through interactive new_session admission.
			if old := c.items[row.ItemID]; old != nil && old.lane() == lane && old.OrphanStop == nil &&
				!c.inflight[old.ID] && !c.takeoverStops[old.ID] && (old.Status == queueStatusCancelled || detachedTurn(old)) {
				if evidence, ok := c.orphanCandidate(old, view, now); ok {
					for _, pending := range c.laneOrderLocked(lane) {
						if pending.NewSession && c.canDispatchLocked(pending, busyCronPrefix) {
							if err := c.persistOrphanLocked(old, evidence, now); err != nil {
								slog.Warn("queued side recovery not persisted", "item_id", old.ID, "error", err)
							}
							break
						}
					}
				}
			}
			if stop, matched := c.claimDirectPreemptLocked(it.Instance, lane, row, now, busyCronPrefix); matched {
				preempting[lane] = true
				if stop.request.Preempt {
					directStops = append(directStops, stop)
				}
			}
			continue
		}
		if c.directPreempts[lane].inFlight {
			for _, head := range c.laneOrderLocked(lane) {
				if !head.Preempt || !c.queueItemDispatchableLocked(head) {
					continue
				}
				if head.hasFallback() {
					if halted, err := c.isItemGroupHalted(head); err != nil || halted {
						continue
					}
				}
				if prefix := cronQueuePrefix(head.IdempotencyKey); prefix != "" {
					busyCronPrefix[prefix] = true
				}
			}
			continue
		}
		for _, head := range c.laneOrderLocked(lane) {
			if !c.canDispatchLocked(head, busyCronPrefix) {
				continue
			}
			next := head.clone()
			next.clearCompletionPreempt()
			next.Status, next.DispatchedAt, next.WaitsSince = queueStatusRunning, &now, nil
			next.StartedAt, next.ExecutionStartedAt, next.TurnID = nil, nil, ""
			next.Attempt = rand.Text()
			if next.RestartPending {
				next.Attempt = fmt.Sprintf("%s:resume:%d", next.IdempotencyKey, next.RestartResumes)
			}
			next.clearStall()
			c.prepareDispatchLocked(next)
			next.note(now, queueStatusRunning, "dispatched")
			if err := c.commitLocked("dispatched", next); err != nil {
				slog.Error("queue dispatch not persisted", "item_id", head.ID, "error", err)
			} else {
				if prefix := cronQueuePrefix(next.IdempotencyKey); prefix != "" {
					busyCronPrefix[prefix] = true
				}
				launch = append(launch, next)
			}
			break
		}
	}
	sessionStops := c.sessionStallsLocked(items, views, now, preempting)
	for _, it := range launch {
		c.inflight[it.ID] = true
	}
	c.mu.Unlock()
	for _, probe := range probes {
		c.spawn(probe)
	}
	for _, it := range launch {
		c.spawn(func() { c.dispatch(ctx, it) })
	}
	for _, it := range orphans {
		c.spawn(func() { c.requestOrphanStop(ctx, it) })
	}
	for _, it := range stops {
		c.spawn(func() { c.requestAutoStop(ctx, it) })
	}
	for _, stop := range takeovers {
		c.spawn(func() { c.stopSupersededTurn(ctx, stop.instance, stop.request) })
	}
	for _, stop := range sessionStops {
		c.spawn(func() { c.requestSessionStop(ctx, stop) })
	}
	for _, stop := range directStops {
		c.spawn(func() { c.requestDirectPreempt(ctx, stop) })
	}
}

func (c *queueCenter) staleDispatchedTurnReasonLocked(it *queueItem, view queueView, now time.Time) string {
	if !it.hasDispatchedTurn() {
		return ""
	}
	if it.StopRequestedAt != nil && !it.StopFailed {
		return "" // a pending stop receipt wins; after a failed stop fall back to lost-finish/timeouts
	}
	if it.StartedAt == nil {
		if now.Sub(*it.DispatchedAt) >= c.dispatchTimeout && !c.inflight[it.ID] {
			return "dispatch_failed"
		}
		return ""
	}
	if freshOrphanView(view, now) && view.FetchedAt.After(*it.StartedAt) && turnAbsent(it, view) {
		return "lost-finish"
	}
	if reason := disconnectedTurnReason(it, view, now); reason != "" {
		return reason
	}
	if c.turnTimedOut(it, view, now) {
		return it.timeoutReason(now)
	}
	return ""
}

// turnTimedOut is shared by the scheduler and admission paths that can
// initiate recovery before the next tick. Never slide StartedAt on renewal.
func (c *queueCenter) turnTimedOut(it *queueItem, v queueView, now time.Time) bool {
	age := now.Sub(*it.StartedAt)
	if age < c.turnTimeout {
		return false
	}
	if age >= c.hardTurnTimeout {
		return true
	}
	// Avoid dropping a replayed turn before the first poll or on one
	// transient poll failure. disconnectedTurnReason handles grace expiry.
	if v.uninitialized() || (!v.Reachable && v.UnreachableSince != nil && now.Sub(*v.UnreachableSince) < queueExecutorGrace) {
		return false
	}
	if !freshOrphanView(v, now) || !v.FetchedAt.After(*it.StartedAt) {
		return true
	}
	row, ok := v.session(it.Project, it.SessionKey)
	// Older executors omit attempt. An exact item and turn may still keep
	// work alive, but conditional stops always require both identifiers.
	if !ok || row.State != "busy" || row.Halted || row.Finished || row.StopStarted ||
		row.ItemID != it.ID || row.TurnID == "" || row.TurnID != it.TurnID ||
		(row.Attempt != "" && row.Attempt != it.Attempt) || row.LastEventAt == nil || row.LastEventAt.IsZero() {
		return true
	}
	quiet := now.Sub(*row.LastEventAt)
	return quiet < 0 || quiet > c.idleSilence
}

func (it *queueItem) timeoutReason(at time.Time) string {
	return "timed_out: no finished report within " + at.Sub(*it.StartedAt).Truncate(time.Second).String()
}

// Both manual reconciliation and the scheduler honor the same grace period.
func disconnectedTurnReason(it *queueItem, view queueView, now time.Time) string {
	if !view.Reachable && view.UnreachableSince != nil &&
		now.Sub(*view.UnreachableSince) >= queueExecutorGrace {
		return "lost-finish: executor unreachable"
	}
	if !view.Known && now.Sub(*it.StartedAt) >= queueExecutorGrace {
		return "lost-finish: executor unknown"
	}
	return ""
}

func (c *queueCenter) checkRunningLocked(it *queueItem, view queueView, views map[string]queueView, now time.Time) bool {
	resumable := c.resumeAfterRestart && (it.Kind == queueKindOrder || it.Kind == queueKindCompletion)
	if resumable && queueExecutionRestarted(it, view) {
		return c.resumeRestartLocked(it)
	}
	reason := c.staleDispatchedTurnReasonLocked(it, view, now)
	if reason == "" {
		return false
	}
	if strings.HasPrefix(reason, "timed_out") {
		if row, ok := view.session(it.Project, it.SessionKey); ok && row.ItemID == it.ID && row.TurnID == it.TurnID && row.TurnID != "" {
			if _, ok := c.orphanCandidate(it, view, now); ok {
				if err := c.persistOrphanLocked(it, row, now); err != nil {
					slog.Warn("timeout stop not persisted", "error", err)
				}
			}
			// Incomplete, halted or finished observations must not fall through
			// to an unconditional failure or stall stop.
			return true
		}
	}
	return c.failRunningLocked(it, views, reason)
}

func (c *queueCenter) failRunningLocked(it *queueItem, views map[string]queueView, reason string) bool {
	resumable := c.resumeAfterRestart && (it.Kind == queueKindOrder || it.Kind == queueKindCompletion)
	// A missed poll is not proof of exit at the hard deadline. Preserve
	// pre-deadline failover and the separate confirmed-failure path.
	if it.hasFallback() && !c.orphanProtected(it) {
		handled, err := c.failOrFallbackLocked(it, views, reason, reason, "", "")
		if err != nil {
			slog.Error("queue fallback after running failure not persisted", "item_id", it.ID, "error", err)
			return false
		}
		if handled {
			return true
		}
	}
	if reason == "lost-finish: executor unreachable" && resumable {
		next := c.failedItem(it, reason)
		next.CheckRestart = true
		return c.persistFailedItemLocked(next, reason)
	}
	return c.persistFailureLocked(it, reason)
}

func (c *queueCenter) persistFailureLocked(it *queueItem, reason string) bool {
	return c.persistFailedItemLocked(c.failedItem(it, reason), reason)
}

func (c *queueCenter) persistFailedItemLocked(it *queueItem, reason string) bool {
	if err := c.finishLocked(it, reason); err != nil {
		slog.Error("queue failure not persisted", "item_id", it.ID, "error", err)
		return false
	}
	return true
}

func (c *queueCenter) clearUnstartedWakeRotateStopLocked(it *queueItem, attempt string) {
	if it == nil || attempt == "" {
		return
	}
	clearPreempt := it.PreemptStopAttempt == attempt && it.PreemptStopTurnID == ""
	clearCancel := it.CancelStopPending && it.Attempt == attempt && it.TurnID == ""
	if !clearPreempt && !clearCancel {
		return
	}
	next := it.clone()
	if clearPreempt {
		next.PreemptStopAttempt = ""
	}
	if clearCancel {
		next.CancelStopPending, next.StopRecheckAfter = false, nil
	}
	if err := c.commitLocked("wake rotate stopped before start", next); err != nil {
		slog.Warn("queue wake rotate stop cleanup not persisted", "item_id", it.ID, "error", err)
	}
}

func (c *queueCenter) dispatch(ctx context.Context, snapshot *queueItem) {
	c.mu.Lock()
	current := c.items[snapshot.ID]
	if current == nil || current.Status != queueStatusRunning || current.Attempt != snapshot.Attempt {
		if current != nil && current.CancelStopPending && current.Attempt == snapshot.Attempt && current.TurnID == "" {
			// This launch did not send a start request, but an earlier
			// request for the same attempt may have been ambiguous.
			c.deferCancelledStopRecheckLocked(current, c.now())
		}
		delete(c.inflight, snapshot.ID)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	req := queueTurnRequest{ItemID: snapshot.ID, Attempt: snapshot.Attempt, Project: snapshot.Project, SessionKey: snapshot.SessionKey,
		NewSession: snapshot.NewSession, Prompt: snapshot.Prompt, Visible: snapshot.Visible != nil && snapshot.Visible.PostToChat,
		StallAfter: c.stallAfter, Mute: snapshot.Visible != nil && snapshot.Visible.Mute}
	if snapshot.DispatchBody != "" {
		req.DispatchPrompt = snapshot.DispatchBody
	}
	if snapshot.RestartPending {
		prefix := "从工作树和 run 现场续做。\n\n"
		if snapshot.Kind == queueKindCompletion {
			prefix = "上次处理回执因服务重启中断，请核对现场后继续处理。\n\n"
		}
		req.Prompt = prefix + req.Prompt
		if req.DispatchPrompt != "" {
			req.DispatchPrompt = prefix + req.DispatchPrompt
		}
	}
	if snapshot.WakeRotate {
		// A replayed running receipt bypasses the queued lane halt check.
		if halted, err := c.halt(snapshot.SessionKey); err != nil || halted {
			c.mu.Lock()
			if it := c.items[snapshot.ID]; it != nil && it.Status == queueStatusRunning && it.StartedAt == nil && it.Attempt == snapshot.Attempt {
				next, now := it.clone(), c.now()
				next.Status, next.DispatchedAt, next.CoalescedCompletions = queueStatusQueued, nil, nil
				next.note(now, queueStatusQueued, "wake rotate halted")
				if err := c.commitLocked("wake rotate halted", next); err != nil {
					slog.Error("queue wake rotate requeue not persisted", "item_id", it.ID, "error", err)
				}
			} else {
				c.clearUnstartedWakeRotateStopLocked(it, snapshot.Attempt)
			}
			delete(c.inflight, snapshot.ID)
			c.mu.Unlock()
			c.signal()
			return
		}
		reason := "rotation unavailable"
		if c.rotateTarget != nil {
			target := queueSource{Instance: snapshot.Instance, Project: snapshot.Project, SessionKey: snapshot.SessionKey}
			rotCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			op, status, err := c.rotateTarget(rotCtx, target, "wake-rot-"+snapshot.ID, snapshot.Prompt)
			cancel()
			if err == nil && ((status == http.StatusOK && op.Status == "SWITCHED") || (status == http.StatusAccepted && op.Status == "SCHEDULED")) {
				c.mu.Lock()
				delete(c.inflight, snapshot.ID)
				if it := c.items[snapshot.ID]; it != nil && it.Status == queueStatusRunning && it.StartedAt == nil && it.Attempt == snapshot.Attempt {
					now := c.now()
					next := it.clone()
					next.Status, next.Result, next.FinishedAt = queueStatusDone, queueResultDelivered, &now
					next.Summary = fmt.Sprintf("rotated lane target=%s status=%s request_id=%s", op.TargetID, op.Status, op.RequestID)
					next.note(now, queueStatusDone, "wake rotate delivered")
					if err := c.commitLocked("wake rotate delivered", next); err != nil {
						slog.Error("persist wake rotation", "item", snapshot.ID, "error", err)
					}
				} else {
					c.clearUnstartedWakeRotateStopLocked(it, snapshot.Attempt)
				}
				c.mu.Unlock()
				c.signal()
				return
			}
			if err != nil {
				reason = strings.Join(strings.Fields(err.Error()), " ")
			} else if status == http.StatusOK || status == http.StatusAccepted {
				reason = fmt.Sprintf("HTTP %d status=%s", status, op.Status)
				if msg := strings.Join(strings.Fields(op.Error), " "); msg != "" {
					reason += " " + msg
				}
			} else {
				reason = fmt.Sprintf("HTTP %d", status)
			}
		}
		c.mu.Lock()
		if it := c.items[snapshot.ID]; it == nil || it.Status != queueStatusRunning || it.StartedAt != nil || it.Attempt != snapshot.Attempt {
			c.clearUnstartedWakeRotateStopLocked(it, snapshot.Attempt)
			delete(c.inflight, snapshot.ID)
			c.mu.Unlock()
			c.signal()
			return
		}
		c.mu.Unlock()
		header := fmt.Sprintf("【远程轮换已降级为当前会话回醒｜原因：%s】\n\n", reason)
		req.Prompt = header + req.Prompt
		if req.DispatchPrompt != "" {
			req.DispatchPrompt = header + req.DispatchPrompt
		}
	}
	report, status, err := c.startTurn(ctx, snapshot.Instance, req)
	isStopMarker503 := err != nil && status == http.StatusServiceUnavailable &&
		strings.Contains(strings.ToLower(err.Error()), "stop marker")
	var views map[string]queueView
	if err != nil && !isStopMarker503 && snapshot.hasFallback() && c.views != nil &&
		(status == http.StatusNotFound || status == http.StatusBadRequest || status == http.StatusServiceUnavailable) {
		views = c.views()
	}

	c.mu.Lock()
	it := c.items[snapshot.ID]
	if it != nil && it.PreemptStopAttempt != "" && it.PreemptStopAttempt == snapshot.Attempt {
		var stop queueStopRequest
		var claimed bool
		if err == nil {
			it = c.recordPreemptStopTurnLocked(it, report.TurnID)
			stop, claimed = c.claimTakeoverStopLocked(it)
		} else if status >= http.StatusBadRequest && status < http.StatusInternalServerError &&
			status != http.StatusRequestTimeout && it.PreemptStopTurnID == "" {
			// Explicit rejection confirms there is no old turn to stop.
			// Keep the attempt on an ambiguous transport or server error for fleet reconciliation.
			next := it.clone()
			next.PreemptStopAttempt = ""
			if storeErr := c.commitLocked("preempted start rejected", next); storeErr != nil {
				slog.Warn("queue preempted start rejection not persisted", "item_id", it.ID, "error", storeErr)
			}
		}
		delete(c.inflight, snapshot.ID)
		c.mu.Unlock()
		if claimed {
			c.stopSupersededTurn(ctx, it.Instance, stop)
		}
		c.signal()
		return
	}
	if it != nil && it.Status == queueStatusCancelled && it.SupersededBy != "" && it.Attempt == snapshot.Attempt && err == nil {
		stop := it.clone()
		stop.TurnID = report.TurnID
		req, claimed := c.claimTakeoverStopLocked(stop)
		delete(c.inflight, snapshot.ID)
		c.mu.Unlock()
		if claimed {
			c.stopSupersededTurn(ctx, stop.Instance, req)
		}
		return
	}
	if it != nil && it.Status == queueStatusCancelled && it.CancelStopPending && it.Attempt == snapshot.Attempt {
		switch {
		case err == nil && report.TurnID != "":
			// Cancel can beat the start response. Reconcile and stop only the
			// attempt that was actually accepted by the executor.
			report.Attempt = snapshot.Attempt
			if err := c.reconcileCancelledTurnLocked(it, "started", report); err != nil {
				slog.Warn("queue cancelled start not persisted", "item_id", it.ID, "error", err)
			}
		case err != nil && status >= http.StatusBadRequest && status < http.StatusInternalServerError &&
			status != http.StatusRequestTimeout && it.TurnID == "":
			next := it.clone()
			next.CancelStopPending, next.StopRecheckAfter = false, nil
			if storeErr := c.commitLocked("cancelled start rejected", next); storeErr != nil {
				slog.Warn("queue cancelled start rejection not persisted", "item_id", it.ID, "error", storeErr)
			}
		case it.TurnID == "":
			// A snapshot fetched while the start was outstanding cannot
			// establish absence. Recheck from when the request settled.
			c.deferCancelledStopRecheckLocked(it, c.now())
		}
		delete(c.inflight, snapshot.ID)
		c.mu.Unlock()
		c.signal()
		return
	}
	defer c.mu.Unlock()
	delete(c.inflight, snapshot.ID)
	if it == nil || it.Status != queueStatusRunning || it.StartedAt != nil || it.Attempt != snapshot.Attempt {
		return
	}
	switch {
	case err == nil:
		if err := c.markStartedLocked(it, report.TurnID, report.StartedAt); err != nil {
			slog.Error("queue start not persisted", "item_id", it.ID, "error", err)
		}
	case status == http.StatusConflict || status == http.StatusLocked || isStopMarker503:
		next, now := it.clone(), c.now()
		next.Status, next.DispatchedAt = queueStatusQueued, nil
		next.CoalescedCompletions = nil
		next.note(now, queueStatusQueued, fmt.Sprintf("requeued: executor HTTP %d", status))
		if err := c.commitLocked("executor busy or stopped", next); err != nil {
			slog.Error("queue requeue not persisted", "item_id", it.ID, "error", err)
		}
	case status == http.StatusRequestEntityTooLarge:
		c.persistFailureLocked(it, fmt.Sprintf("rejected by executor: %v", err))
	case status == http.StatusNotFound || status == http.StatusBadRequest:
		if it.hasFallback() {
			handled, fbErr := c.failOrFallbackLocked(it, views, fmt.Sprintf("rejected by executor: %v", err), err.Error(), "", "")
			if fbErr != nil {
				slog.Error("queue fallback after executor rejection not persisted", "item_id", it.ID, "error", fbErr)
			}
			if handled {
				break
			}
		}
		c.persistFailureLocked(it, fmt.Sprintf("rejected by executor: %v", err))
	case status == http.StatusServiceUnavailable && it.hasFallback():
		handled, fbErr := c.failOrFallbackLocked(it, views, queueReasonExecutorUnavail, err.Error(), "", "")
		if fbErr != nil {
			slog.Error("queue fallback after 503 not persisted", "item_id", it.ID, "error", fbErr)
		}
		if !handled {
			slog.Warn("queue dispatch pending retry", "item_id", it.ID, "status", status, "error", err)
		}
	default:
		// Unknown outcomes are retried with the same attempt until the
		// dispatch deadline. The execution endpoint deduplicates the request.
		slog.Warn("queue dispatch pending retry", "item_id", it.ID, "status", status, "error", err)
	}
}

func (c *queueCenter) run(ctx context.Context) {
	ticker := time.NewTicker(c.tick)
	defer ticker.Stop()
	defer c.cronWG.Wait()
	for ctx.Err() == nil {
		c.step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.kick:
		}
	}
}

func (c *queueCenter) applyDepth(nodes []queueFleetNode) {
	c.mu.Lock()
	defer c.mu.Unlock()
	depth := make(map[string]int)
	for _, it := range c.items {
		if it.Status == queueStatusQueued && it.Executor != nil {
			depth[it.lane()]++
		}
	}
	for i := range nodes {
		// Remote rows also back the scheduler's fleet view.
		nodes[i].Sessions = slices.Clone(nodes[i].Sessions)
		for j := range nodes[i].Sessions {
			row := &nodes[i].Sessions[j]
			row.QueueDepth = depth[nodes[i].Instance+"\x00"+row.Project+"\x00"+row.SessionKey]
		}
	}
}

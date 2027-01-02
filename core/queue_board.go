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

func (w *queueWaits) clone() *queueWaits {
	if w == nil {
		return nil
	}
	cp := &queueWaits{Text: w.Text}
	if w.IDs != nil {
		cp.IDs = append([]string(nil), w.IDs...)
	}
	return cp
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
		if dep := c.items[id]; dep == nil || dep.Status != queueStatusDone || dep.Result == queueResultBlocked {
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
	Prompt       *string         `json:"prompt"`
	Priority     *string         `json:"priority"`
	Board        *queueBoard     `json:"board"`
	Line         *string         `json:"line"`
	Due          *string         `json:"due"`
	State        string          `json:"state"`
	Reason       string          `json:"reason"`
	Evidence     []string        `json:"evidence"`
	WaitsOn      json.RawMessage `json:"waits_on"`
	Executor     json.RawMessage `json:"executor"`
	Stage        *string         `json:"stage"`
	DocOnly      *bool           `json:"doc_only"`
	SoloEvidence json.RawMessage `json:"solo_evidence"`
	LinearOrder  json.RawMessage `json:"linear_order"`
	TrainID      *string         `json:"train_id"`
	RepoRef      json.RawMessage `json:"repo_ref"`
}

func (c *queueCenter) cancel(id, reason string) (*queueItem, int, error) {
	if strings.TrimSpace(reason) == "" {
		return nil, http.StatusBadRequest, errors.New("cancellation requires a reason")
	}
	return c.patch(id, queuePatchRequest{State: queueStatusCancelled, Reason: reason})
}

func (c *queueCenter) patch(id string, req queuePatchRequest) (*queueItem, int, error) {
	bad := func(text string) (*queueItem, int, error) { return nil, http.StatusBadRequest, errors.New(text) }
	if req.State != "" && !validQueueState(req.State) {
		return bad("unknown state")
	}
	reason := strings.TrimSpace(req.Reason)
	added := queueEvidence(nil, req.Evidence, "")
	cancelling := req.State == queueStatusCancelled
	if cancelling && reason == "" && len(added) == 0 {
		return bad("cancellation requires a reason")
	}
	soloEvidenceNull := req.SoloEvidence != nil && strings.TrimSpace(string(req.SoloEvidence)) == "null"
	var soloEvidence *queueSoloEvidence
	if req.SoloEvidence != nil && !soloEvidenceNull {
		if err := json.Unmarshal(req.SoloEvidence, &soloEvidence); err != nil {
			return bad("solo_evidence must be an object")
		}
		soloEvidence = soloEvidence.normalize()
	}
	var linearOrder []string
	if req.LinearOrder != nil && strings.TrimSpace(string(req.LinearOrder)) != "null" {
		if err := json.Unmarshal(req.LinearOrder, &linearOrder); err != nil {
			return bad("linear_order must be a list of item IDs")
		}
		linearOrder = normalizeQueueIDList(linearOrder)
	}
	repoRefNull := req.RepoRef != nil && strings.TrimSpace(string(req.RepoRef)) == "null"
	var repoRef *queueRepoRef
	if req.RepoRef != nil && !repoRefNull {
		if err := json.Unmarshal(req.RepoRef, &repoRef); err != nil {
			return bad("repo_ref must be an object")
		}
		if repoRef != nil && repoRef.PRNumber < 0 {
			return bad("repo_ref.pr_number must be >= 0")
		}
		repoRef = repoRef.normalize()
	}
	var orphanChange *queueItem
	var executor *queueSource
	if req.Executor != nil && !cancelling {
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
	if c.views != nil && (req.State != "" || req.Executor != nil || req.Prompt != nil ||
		req.Stage != nil || req.TrainID != nil || req.LinearOrder != nil || req.WaitsOn != nil || req.SoloEvidence != nil) {
		views = c.views()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	it := c.items[id]
	if it == nil {
		return nil, http.StatusNotFound, errors.New("item not found")
	}
	conflict := func(text string) (*queueItem, int, error) { return nil, http.StatusConflict, errors.New(text) }
	if it.Status == queueStatusCancelled && cancelling &&
		req.Prompt == nil && req.Priority == nil && req.Board == nil && req.Line == nil &&
		req.Due == nil && req.WaitsOn == nil && req.Executor == nil &&
		req.Stage == nil && req.DocOnly == nil && req.SoloEvidence == nil &&
		req.LinearOrder == nil && req.TrainID == nil && req.RepoRef == nil {
		// Only a pure repeat cancellation acknowledges the original outcome.
		return it.clone(), http.StatusOK, nil
	}
	if it.Status == queueStatusCancelled {
		return conflict("finished items cannot be changed")
	}
	now := c.now()
	reopenDAGRegression := false
	if it.Status == queueStatusDone {
		// DAG items marked done at solo_verified/aligned (and not blocked) may continue
		// advancing their DAG lifecycle (stage -> aligned -> merged, train_id, solo_evidence,
		// repo_ref, linear_order, doc_only, evidence) until stage reaches merged, OR regress
		// below solo_verified (semantic-conflict downgrade / Train Eject), reopening to queued.
		targetStage := it.Stage
		if req.Stage != nil {
			targetStage = strings.TrimSpace(*req.Stage)
			if it.Stage != "" && targetStage == "" {
				return bad("cannot clear stage on a finished DAG item")
			}
		}
		isRegression := req.Stage != nil && targetStage != "" && validQueueStage(targetStage) && !queueStageRequiresEvidence(targetStage)
		if isRegression && it.Stage != "" && it.Stage != queueStageMerged && it.Result != queueResultBlocked &&
			(req.State == "" || req.State == queueStatusQueued) &&
			req.Prompt == nil && req.Priority == nil && req.Board == nil && req.Line == nil &&
			req.Due == nil && req.WaitsOn == nil && req.Executor == nil {
			if reason == "" && len(added) == 0 {
				return bad("regressing a done DAG item requires evidence or a reason")
			}
			reopenDAGRegression = true
		} else {
			trainEjectOnly := it.Result == queueResultBlocked && it.TrainID != "" &&
				req.TrainID != nil && strings.TrimSpace(*req.TrainID) == "" &&
				req.State == "" && req.Prompt == nil && req.Priority == nil &&
				req.Line == nil && req.Board == nil && req.Due == nil &&
				req.WaitsOn == nil && req.Executor == nil &&
				req.Stage == nil && req.DocOnly == nil && req.SoloEvidence == nil &&
				req.LinearOrder == nil && req.RepoRef == nil
			dagOnlyPatch := req.State == "" && req.Prompt == nil && req.Priority == nil &&
				req.Board == nil && req.Line == nil && req.Due == nil &&
				req.WaitsOn == nil && req.Executor == nil &&
				(req.Stage != nil || req.DocOnly != nil || req.SoloEvidence != nil ||
					req.LinearOrder != nil || req.TrainID != nil || req.RepoRef != nil ||
					len(added) > 0 || reason != "")
			if !trainEjectOnly && (it.Stage == "" || it.Stage == queueStageMerged || it.Result == queueResultBlocked || !dagOnlyPatch) {
				return conflict("finished items cannot be changed")
			}
		}
	}
	if req.Prompt != nil && strings.TrimSpace(*req.Prompt) == "" {
		return bad("prompt cannot be empty")
	}
	if req.Priority != nil && !validQueuePriority(*req.Priority) {
		return bad("priority must be P0, P1, P2 or P3")
	}
	if req.Due != nil && reason == "" {
		return bad("changing due requires a reason")
	}
	var waits *queueWaits
	if req.WaitsOn != nil && json.Unmarshal(req.WaitsOn, &waits) != nil {
		return bad("waits_on must be a list of item IDs")
	}
	if req.Executor != nil && cancelling {
		return bad("cannot change executor while cancelling")
	}
	if cancelling && req.Prompt != nil && (c.orphanProtected(it) || detachedTurn(it)) {
		return conflict("cannot replace a timed-out order while cancelling")
	}
	if !cancelling && (req.State != "" || req.Executor != nil || req.Prompt != nil) && c.detachedBusyLocked(it, views[it.Instance], now) {
		// A scheduler pass must not shorten the existing window for manual
		// resolution after a disconnect. Never override an active stop.
		if views == nil || it.StartedAt == nil || now.Sub(*it.StartedAt) >= c.turnTimeout ||
			c.inflight[id] || c.takeoverStops[id] || disconnectedTurnReason(it, views[it.Instance], now) == "" {
			return nil, http.StatusConflict, errQueueSessionBusy
		}
	}
	if it.OrphanStop != nil && !cancelling {
		return conflict("waiting for orphan turn to exit")
	}
	var conditional *queueOrphanStop
	if cancelling && it.OrphanStop == nil {
		if row, ok := c.conditionalStopCandidate(it, views[it.Instance], now); ok {
			conditional = &queueOrphanStop{*row.LastEventAt, now}
		}
	}
	reconciledStale := ""
	if it.hasDispatchedTurn() {
		canReconcile := req.State == queueStatusDone || cancelling || req.State == queueStatusQueued
		if canReconcile && views != nil && it.OrphanStop == nil {
			reconciledStale = c.staleDispatchedTurnReasonLocked(it, views[it.Instance], now)
		}
		// A timeout does not authorize dropping ownership or forcing a takeover.
		if canReconcile && it.OrphanStop == nil && it.StartedAt != nil && now.Sub(*it.StartedAt) >= c.turnTimeout && reconciledStale != "lost-finish" {
			if !cancelling {
				return nil, http.StatusConflict, errQueueSessionBusy
			}
			if conditional == nil {
				return conflict("cannot verify timed-out turn")
			}
			reconciledStale = ""
		}
		hasNonCancelConflict := (req.State != "" && req.State != queueStatusCancelled) ||
			req.Prompt != nil || req.Priority != nil || req.Executor != nil || req.WaitsOn != nil
		if hasNonCancelConflict && reconciledStale == "" {
			return conflict("turn is running; use /stop")
		}
	}
	if req.State == queueStatusRunning && it.Status == queueStatusQueued && (it.Executor != nil || executor != nil) {
		return conflict("assigned items enter 进行中 through dispatch")
	}
	if req.State == queueStatusDone && reason == "" && len(added) == 0 {
		return bad("completion or cancellation requires evidence or a reason")
	}

	next := it.clone()
	// Neither a detached attempt nor a pending restart may settle work
	// that an operator has replaced before its next dispatch.
	if it.Status == queueStatusQueued && (it.Executor == nil || it.RestartPending) &&
		(req.Executor != nil || (req.Prompt != nil && *req.Prompt != it.Prompt)) {
		next.Attempt, next.TurnID = "", ""
		next.CheckRestart, next.RestartPending = false, false
	}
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
		} else if req.State == queueStatusCancelled {
			next.TurnID, next.Attempt = "", ""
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
	if req.DocOnly != nil && *req.DocOnly != next.DocOnly {
		next.DocOnly = *req.DocOnly
		changed = append(changed, "doc_only")
	}
	headChanged := false
	if req.SoloEvidence != nil {
		prevHead := ""
		if next.SoloEvidence != nil {
			prevHead = next.SoloEvidence.HeadSHA
		}
		next.SoloEvidence = mergeSoloEvidence(next.SoloEvidence, soloEvidence, soloEvidenceNull)
		if next.SoloEvidence != nil && next.SoloEvidence.HeadSHA != "" && next.SoloEvidence.HeadSHA != prevHead {
			headChanged = true
		}
		changed = append(changed, "solo_evidence")
	}
	if req.RepoRef != nil {
		next.RepoRef = mergeRepoRef(next.RepoRef, repoRef, repoRefNull)
		changed = append(changed, "repo_ref")
	}
	if req.TrainID != nil {
		tid := strings.TrimSpace(*req.TrainID)
		if tid != next.TrainID {
			next.TrainID = tid
			changed = append(changed, "train_id")
		}
	}
	if req.LinearOrder != nil {
		next.LinearOrder = linearOrder
		changed = append(changed, "linear_order")
	}
	if req.Stage != nil {
		st := strings.TrimSpace(*req.Stage)
		if next.Stage != "" && st == "" {
			return bad("cannot clear stage on a DAG item")
		}
		if st != next.Stage {
			next.Stage = st
			if it.Status == queueStatusDone && st == queueStageMerged {
				next.FinishedAt = &now
			}
			changed = append(changed, "stage")
		}
	}
	if next.Coalesce && next.Stage != "" {
		return bad("stage cannot be set on coalescing notifications")
	}
	if queueStageRequiresEvidence(next.Stage) && next.SoloEvidence != nil &&
		(next.SoloEvidence.VerifiedAt == nil || (headChanged && (soloEvidence == nil || soloEvidence.VerifiedAt == nil))) {
		t := now
		next.SoloEvidence.VerifiedAt = &t
	}
	if req.WaitsOn != nil || req.LinearOrder != nil {
		if err := c.validateLinearOrderLocked(id, next.WaitsOn, next.LinearOrder); err != nil {
			return nil, http.StatusBadRequest, err
		}
	}
	if req.Executor != nil {
		if next.Status != queueStatusQueued {
			return conflict("only pending items can be reassigned")
		}
		next.CronRetry = nil
		next.assign(executor)
		if next.lane() != it.lane() {
			next.clearDirectPreempt()
		}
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
				var why string
				why, orphanChange = c.sideAdmissionLocked(executor, views, id)
				if why != "" {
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
	if reopenDAGRegression {
		next.Status = queueStatusQueued
		next.Result = ""
		next.FinishedAt = nil
		next.DispatchedAt = nil
		next.StartedAt = nil
		next.ExecutionStartedAt = nil
		next.TurnID = ""
		next.Attempt = ""
		next.clearCompletionPreempt()
		next.CoalescedCompletions = nil
		next.CheckRestart, next.RestartPending = false, false
		next.clearStall()
		if reason != "" {
			next.Reason = reason
		} else if len(added) > 0 {
			next.Reason = added[0]
		}
		if next.Executor != nil {
			// Hold auto-dispatch until explicitly reassigned/re-dispatched so a
			// semantic-conflict downgrade or Train Eject does not replay a stale prompt
			// or bypass lane capacity limits.
			next.RetryHeld = true
			next.LastError = next.Reason
		}
		changed = append(changed, "state")
	} else if req.State != "" && req.State != queueStatusCancelled && req.State != next.Status {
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
			next.RetryHeld = false
		}
		changed = append(changed, "state")
	}
	keepsQueuedLane := !cancelling && !it.RetryHeld && it.Status == queueStatusQueued && next.Status == queueStatusQueued &&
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
	if req.State == queueStatusCancelled {
		if reason == "" {
			reason = added[0]
		}
		note := c.markCancelled(next, reason)
		if err := next.validateStageEvidence(); err != nil {
			return nil, http.StatusBadRequest, err
		}
		if err := c.validateStageOrderLocked(next); err != nil {
			return nil, http.StatusBadRequest, err
		}
		if conditional != nil {
			next.OrphanStop = conditional
		}
		if reconciledStale == "" {
			c.prepareCancelledStop(next, it)
		}
		if err := c.cancelDependenciesLocked(next, note, views); err != nil {
			return nil, http.StatusServiceUnavailable, fmt.Errorf("queue state not persisted: %w", err)
		}
		c.signal()
		return next.clone(), http.StatusOK, nil
	}
	if err := next.validateStageEvidence(); err != nil {
		return nil, http.StatusBadRequest, err
	}
	if err := c.validateStageOrderLocked(next); err != nil {
		return nil, http.StatusBadRequest, err
	}
	if len(changed) == 0 {
		return it.clone(), http.StatusOK, nil
	}
	note := "patched: " + strings.Join(changed, ", ")
	next.note(now, next.Status, note)
	var err error
	switch {
	case req.State == queueStatusDone && it.Status != queueStatusDone:
		wakeSuffix := ""
		if next.Stage != "" {
			wakeSuffix = fmt.Sprintf(":r%d", next.Revision+1)
		}
		err = c.finishWakeWithViewsLocked(next, note, wakeSuffix, false, views)
	default:
		wakes := c.queueDAGEffectsLocked(map[string]*queueItem{it.ID: it}, []*queueItem{next}, nil, views)
		changes := []*queueItem{next}
		if orphanChange != nil {
			changes = append(changes, orphanChange)
		}
		err = c.commitWakesLocked(note, changes, wakes)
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
	board, line, state, priority, instance, sessionKey, kind, idempotencyKey, stage, trainID string
	limit                                                                                    int
	after, before                                                                            int64
	hasAfter, hasBefore                                                                      bool
	since, terminalSince                                                                     time.Time
	open, overdue, includeHistory, summary, all, asc                                         bool
	defaultTerminalWindow                                                                    bool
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
		stage:          strings.TrimSpace(get("stage")), trainID: strings.TrimSpace(get("train_id")),
		open: get("open") == "true", overdue: get("overdue") == "true", includeHistory: get("include") == "history",
		summary: true, defaultTerminalWindow: defaultTerminalWindow,
	}
	if f.stage != "" && !validQueueStage(f.stage) {
		return f, errors.New("unknown stage filter")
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
		(f.stage != "" && it.Stage != f.stage) || (f.trainID != "" && it.TrainID != f.trainID) ||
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
		// Active DAG items (stage set, not yet merged, and not a resolved blocker) stay
		// visible under the default window even after solo work sets Status=完成.
		activeDAG := it.Status == queueStatusDone && it.Stage != "" && it.Stage != queueStageMerged &&
			!(it.Result == queueResultBlocked && it.ResolvedBy != "")
		if !f.terminalSince.IsZero() {
			if finished.Before(f.terminalSince) {
				return false
			}
		} else if f.defaultTerminalWindow && !f.all && f.idempotencyKey == "" && !activeDAG {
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

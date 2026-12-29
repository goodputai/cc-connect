package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strings"
)

const (
	queueAppendSupplement = "supplement"
	queueAppendReplace    = "replace"
	queueAppendTakeover   = "takeover"
	queueAppendRecorded   = "recorded"
)

type queueAppendResponse struct {
	ID string `json:"id"`
	queueSteerRecord
}

type queueAppendMatch struct {
	queueSteerRequest
	Executor queueSource `json:"executor"`
	Line     string      `json:"line"`
	Batch    string      `json:"batch"`
}

func (c *queueCenter) registerAppend(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/queue/items/{id}/append", func(w http.ResponseWriter, r *http.Request) {
		var req queueSteerRequest
		if decodeQueueJSON(w, r, &req) {
			c.serveAppend(w, r, r.PathValue("id"), queueAppendMatch{queueSteerRequest: req})
		}
	})
	mux.HandleFunc("POST /v1/queue/append-running", func(w http.ResponseWriter, r *http.Request) {
		var req queueAppendMatch
		if decodeQueueJSON(w, r, &req) {
			c.serveAppend(w, r, "", req)
		}
	})
	mux.HandleFunc("POST /v1/queue/items/{id}/restore", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Source queueSource `json:"source"`
			Reason string      `json:"reason"`
		}
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		status, err := c.restoreSuperseded(r.PathValue("id"), req.Source, strings.TrimSpace(req.Reason))
		if err != nil {
			queueHTTPError(w, status, err)
			return
		}
		apiJSON(w, status, map[string]bool{"ok": true})
	})
}

func (c *queueCenter) serveAppend(w http.ResponseWriter, r *http.Request, id string, req queueAppendMatch) {
	result, status, err := c.appendOrder(r.Context(), id, req)
	if err != nil {
		queueHTTPError(w, status, err)
		return
	}
	apiJSON(w, status, result)
}

func (req *queueSteerRequest) validateAppend() error {
	req.Key, req.Prompt = strings.TrimSpace(req.Key), strings.TrimSpace(req.Prompt)
	req.SupersededBy = strings.TrimSpace(req.SupersededBy)
	if len(req.Replaces) == 0 {
		req.Replaces = nil
	}
	if req.Kind == "" {
		req.Kind = queueAppendSupplement
	}
	if req.Key == "" || len(req.Key) > 256 || req.Prompt == "" || !queueTargetValid(req.Source) {
		return errors.New("idempotency_key (max 256 bytes), source and prompt are required")
	}
	switch req.Kind {
	case queueAppendSupplement:
		if len(req.Replaces) == 0 && req.SupersededBy == "" {
			return nil
		}
	case queueAppendReplace:
		if len(req.Replaces) != 0 && req.SupersededBy == "" {
			for _, part := range req.Replaces {
				if strings.TrimSpace(part) == "" {
					return errors.New("replaces must identify which original instructions are replaced")
				}
			}
			return nil
		}
	case queueAppendTakeover:
		if req.SupersededBy != "" && len(req.Replaces) == 0 {
			return nil
		}
	}
	return errors.New("use supplement, replace with replaces, or takeover with superseded_by")
}

func (c *queueCenter) appendOrder(ctx context.Context, id string, m queueAppendMatch) (queueAppendResponse, int, error) {
	req := m.queueSteerRequest
	if err := req.validateAppend(); err != nil {
		return queueAppendResponse{}, http.StatusBadRequest, err
	}
	if c.disableAppend {
		return queueAppendResponse{}, http.StatusConflict, errors.New("append disabled; enqueue a new order")
	}
	if req.Kind == queueAppendTakeover && c.disableTakeover {
		return queueAppendResponse{}, http.StatusConflict, errors.New("takeover disabled")
	}
	var views map[string]queueView
	if req.Kind == queueAppendTakeover {
		views = c.views()
	}
	m.queueSteerRequest = req
	c.mu.Lock()
	it, status, err := c.findAppendTargetLocked(id, m, req.Key)
	if err != nil {
		c.mu.Unlock()
		return queueAppendResponse{}, status, err
	}
	for _, record := range it.Steers {
		if record.Key != req.Key {
			continue
		}
		c.mu.Unlock()
		if !reflect.DeepEqual(record.queueSteerRequest, req) {
			return queueAppendResponse{}, http.StatusConflict, errors.New("append key already used for a different request")
		}
		return queueAppendResponse{it.ID, record}, http.StatusOK, nil
	}
	if c.orphanProtected(it) || (req.Kind == queueAppendTakeover && c.detachedBusyLocked(it, views[it.Instance], c.now())) {
		c.mu.Unlock()
		return queueAppendResponse{}, http.StatusConflict, errors.New("waiting for orphan turn to exit")
	}
	if it.Kind == queueKindCompletion && it.Status != queueStatusRunning {
		c.mu.Unlock()
		if it.Status == queueStatusQueued {
			return queueAppendResponse{}, http.StatusConflict, errors.New("待办回执无需抢停，可随新令合并")
		}
		return queueAppendResponse{}, http.StatusConflict, errors.New("回执已结束，无法抢停")
	}
	if it.Status != queueStatusQueued && it.Status != queueStatusRunning {
		c.mu.Unlock()
		return queueAppendResponse{}, http.StatusConflict, errors.New("order ended; enqueue a new order or place it after this order")
	}
	next := it.clone()
	// A fresh, explicit append from the recorded source can resume a held
	// order. Idempotent replays above leave status and capacity unchanged.
	if id != "" && it.Status == queueStatusQueued && it.RetryHeld && req.Kind != queueAppendTakeover {
		if !sameQueueSource(req.Source, it.Source) {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusForbidden, errors.New("only the recorded source may resume this order")
		}
		if it.Executor == nil {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusConflict, errors.New("held order requires an executor assignment")
		}
		if !queueLaneAdmits(c.laneOrderLocked(it.lane()), it.Priority) {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusTooManyRequests, errors.New("session queue is full")
		}
		next.RetryHeld, next.LastError = false, ""
	}
	rec := queueSteerRecord{
		queueSteerRequest: req, Number: len(it.Steers) + 1,
		At: c.now(), State: queueAppendRecorded,
	}
	if it.hasDispatchedTurn() {
		rec.Attempt, rec.TurnID = it.Attempt, it.TurnID
		rec.Offered = req.Kind != queueAppendTakeover && it.TurnID != "" && c.steerTurn != nil &&
			it.appendOfferedThrough(true) == it.appendCount()
	}
	if req.Kind == queueAppendTakeover {
		if req.SupersededBy == it.ID {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusBadRequest, errors.New("an order cannot take over itself")
		}
		replacement := c.items[req.SupersededBy]
		if replacement == nil || replacement.Kind != queueKindOrder {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusNotFound, errors.New("takeover replacement order not found")
		}
		if replacement.lane() != it.lane() {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusConflict, errors.New("takeover replacement must belong to the same executor lane")
		}
		if it.Kind == queueKindCompletion && (replacement.Executor == nil || replacement.Status != queueStatusQueued) {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusConflict, errors.New("回执抢停的替代令必须已分配执行方且处于待办")
		}
		if replacement.Executor == nil || (replacement.Status != queueStatusQueued && replacement.Status != queueStatusRunning) {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusConflict, errors.New("takeover replacement order must be assigned and queued or running")
		}
		if slices.Contains(replacement.WaitsOn.dependencies(), it.ID) || slices.Contains(replacement.LinearOrder, it.ID) {
			c.mu.Unlock()
			return queueAppendResponse{}, http.StatusConflict, errors.New("takeover replacement order cannot depend on the order being taken over")
		}
		if it.Kind == queueKindCompletion {
			c.requeuePreemptedCompletion(next, req.SupersededBy, req.Prompt)
		} else {
			c.markSuperseded(next, req.SupersededBy, req.Prompt)
			if err := c.validateStageOrderLocked(next); err != nil {
				c.mu.Unlock()
				return queueAppendResponse{}, http.StatusBadRequest, err
			}
		}
	}
	next.Steers = append(next.Steers, rec)
	next.note(c.now(), next.Status, fmt.Sprintf("append #%d %s by %s", rec.Number, req.Kind, req.Source.SessionKey))
	if it.Kind == queueKindCompletion {
		err = c.commitLocked("completion preempted", next)
	} else if req.Kind == queueAppendTakeover {
		changes, wakes := c.queueCancellationEffectsLocked([]*queueItem{next}, []queuePendingWake{
			c.prepareWakeLocked(next, next.Source, ":takeover:"+fmt.Sprint(rec.Number), nil),
		}, views)
		prevByID := make(map[string]*queueItem, len(changes))
		for _, ch := range changes {
			if prev := c.items[ch.ID]; prev != nil {
				prevByID[ch.ID] = prev
			}
		}
		wakes = c.queueDAGEffectsLocked(prevByID, changes, wakes, views)
		err = c.commitWakesLocked("order taken over", changes, wakes)
	} else {
		err = c.commitLocked("order appended", next)
	}
	var stop queueStopRequest
	var claimed bool
	if err == nil && req.Kind == queueAppendTakeover && it.hasDispatchedTurn() {
		stop, claimed = c.claimTakeoverStopLocked(next)
	}
	c.mu.Unlock()
	if err != nil {
		return queueAppendResponse{}, http.StatusServiceUnavailable, err
	}

	result := queueAppendResponse{it.ID, rec}
	if req.Kind == queueAppendTakeover {
		if claimed {
			c.stopSupersededTurn(ctx, next.Instance, stop)
		}
		c.signal()
		return result, http.StatusOK, nil
	}
	if !rec.Offered {
		c.signal()
		return result, http.StatusOK, nil
	}

	injection := rec
	injection.Prompt = formatQueueAppend(rec, true)
	status, err = c.steerTurn(ctx, it.Instance, queueSteerTurnRequest{ItemID: it.ID, queueSteerRecord: injection})
	if err != nil || status != http.StatusOK {
		// The append is durable. A finish without its read receipt causes a
		// continuation even when the transport outcome is unknown.
		return result, http.StatusOK, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.items[it.ID].clone()
	index := slices.IndexFunc(current.Steers, func(record queueSteerRecord) bool { return record.Key == req.Key })
	current.Steers[index].State = queueSteerInjected
	current.note(c.now(), current.Status, fmt.Sprintf("append #%d injected into %s", rec.Number, rec.TurnID))
	if err := c.commitLocked("append injected", current); err != nil {
		return result, http.StatusOK, nil // the durable record remains sufficient for continuation
	}
	result.queueSteerRecord = current.Steers[index]
	return result, http.StatusOK, nil
}

func (c *queueCenter) findAppendTargetLocked(id string, m queueAppendMatch, key string) (*queueItem, int, error) {
	if id != "" {
		if it := c.items[id]; it != nil && (it.Kind == queueKindOrder ||
			(it.Kind == queueKindCompletion && m.Kind == queueAppendTakeover)) {
			return it, http.StatusOK, nil
		}
		return nil, http.StatusNotFound, errors.New("queue order not found")
	}
	if !queueTargetValid(&m.Executor) || strings.TrimSpace(m.Line) == "" || strings.TrimSpace(m.Batch) == "" {
		return nil, http.StatusBadRequest, errors.New("executor, line and batch are required")
	}
	lane := m.Executor.Instance + "\x00" + m.Executor.Project + "\x00" + m.Executor.SessionKey
	var current *queueItem
	for _, it := range c.items {
		if it.Kind != queueKindOrder || it.lane() != lane || it.Line != m.Line || it.batchName() != m.Batch {
			continue
		}
		if slices.ContainsFunc(it.Steers, func(rec queueSteerRecord) bool { return rec.Key == key }) {
			return it, http.StatusOK, nil
		}
		if it.hasDispatchedTurn() {
			if current != nil {
				return nil, http.StatusConflict, errors.New("multiple running orders match line and batch")
			}
			current = it
		}
	}
	if current == nil {
		return nil, http.StatusNotFound, errors.New("no running order matches line and batch")
	}
	return current, http.StatusOK, nil
}

func (it *queueItem) appendCount() int {
	for index := len(it.Steers) - 1; index >= 0; index-- {
		if it.Steers[index].Number > 0 && it.Steers[index].Kind != queueAppendTakeover {
			return it.Steers[index].Number
		}
	}
	return 0
}

func formatQueueAppend(rec queueSteerRecord, receipt bool) string {
	source := ""
	if queueTargetValid(rec.Source) {
		source = rec.Source.Project + "/" + rec.Source.SessionKey
	}
	text := fmt.Sprintf("【队列追加 #%d / %s / %s】\n", rec.Number, rec.Kind, source)
	if len(rec.Replaces) > 0 {
		text += "替换原令这些条款：" + strings.Join(rec.Replaces, "、") + "\n"
	}
	text += rec.Prompt
	if receipt {
		text += fmt.Sprintf("\n完成时以独立一行 【队列处理】{\"read_through\":%d} 回报真正已读的最新追加序号。", rec.Number)
	}
	return text
}

func (c *queueCenter) markSuperseded(item *queueItem, by, reason string) {
	now := c.now()
	item.Status, item.SupersededBy, item.Reason = queueStatusCancelled, by, reason
	item.CoalescedCompletions = nil
	item.Result, item.LastError, item.FinishedAt = "", "", &now
	item.RestartPending, item.CheckRestart = false, false
	item.TakeoverStopFailures, item.TakeoverStopAccepted = 0, false
	item.clearStall()
	item.note(now, item.Status, "superseded_by "+by+": "+reason)
}

const takeoverStopRetryLimit = 3
const takeoverStopLimitError = "接手停止未获执行端确认，已达重试上限，请人工核对原回合"

func takeoverStopNeeded(it *queueItem) bool {
	if it == nil || it.TakeoverStopAccepted || it.TakeoverStopFailures >= takeoverStopRetryLimit {
		return false
	}
	if it.CancelStopPending {
		return it.Status == queueStatusCancelled && it.Attempt != ""
	}
	if it.Kind == queueKindCompletion {
		return it.Status == queueStatusQueued && it.PreemptStopAttempt != "" && it.PreemptStopTurnID != ""
	}
	return it.Status == queueStatusCancelled && it.SupersededBy != "" && it.Executor != nil && it.Attempt != ""
}

// claimTakeoverStopLocked reserves the RPC before dispatch can inspect the lane.
func (c *queueCenter) claimTakeoverStopLocked(it *queueItem) (queueStopRequest, bool) {
	req := queueStopRequest{ItemID: it.ID, Attempt: it.Attempt, TurnID: it.TurnID, Takeover: true}
	if it.Kind == queueKindCompletion && !it.CancelStopPending {
		req.Attempt, req.TurnID = it.PreemptStopAttempt, it.PreemptStopTurnID
	}
	current := c.items[it.ID]
	if c.stopTurn == nil || req.Attempt == "" || req.TurnID == "" ||
		!matchesTakeoverStop(current, req) || c.takeoverStops[it.ID] ||
		(current.Kind == queueKindCompletion && !current.CancelStopPending && c.preemptLaneRunningLocked(current)) {
		return queueStopRequest{}, false
	}
	if c.takeoverStops == nil {
		c.takeoverStops = make(map[string]bool)
	}
	c.takeoverStops[it.ID] = true
	return req, true
}

// stopSupersededTurn executes an already claimed stop without holding c.mu.
func (c *queueCenter) stopSupersededTurn(ctx context.Context, instance string, req queueStopRequest) {
	wakeScheduler := false
	defer func() {
		c.mu.Lock()
		delete(c.takeoverStops, req.ItemID)
		c.mu.Unlock()
		if wakeScheduler {
			c.signal()
		}
	}()
	if ctx.Err() != nil {
		return
	}

	stopCtx, cancel := context.WithTimeout(ctx, queueHTTPTimeout)
	err := c.stopTurn(stopCtx, instance, req)
	cancel()
	accepted := err == nil || errors.Is(err, errQueueStopPending)

	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.items[req.ItemID]
	if !matchesTakeoverStop(current, req) || (!accepted && ctx.Err() != nil) {
		return
	}
	next := current.clone()
	action := "takeover stop"
	if next.CancelStopPending {
		action = "cancel stop"
	}
	note := action + " accepted"
	var wakes []queuePendingWake
	if accepted {
		next.TakeoverStopAccepted = true
		next.CancelStopPending, next.StopRecheckAfter = false, nil
		next.PreemptStopAttempt, next.PreemptStopTurnID = "", ""
	} else {
		next.TakeoverStopFailures++
		note = fmt.Sprintf("%s failed (%d/%d): %v", action, next.TakeoverStopFailures, takeoverStopRetryLimit, err)
		if next.TakeoverStopFailures == takeoverStopRetryLimit {
			note += ", retry limit reached"
			if next.CancelStopPending {
				next.CancelStopPending, next.StopRecheckAfter = false, nil
				next.LastError = note
			} else {
				next.LastError = takeoverStopLimitError
				if next.Kind == queueKindOrder {
					wakes = append(wakes, c.prepareWakeLocked(next, next.Source, ":takeover-stop-failed:"+req.Attempt, nil))
				}
			}
		} else if next.CancelStopPending {
			next.StopRecheckAfter = c.nextCancelledStopRecheck(c.now())
		}
	}
	next.note(c.now(), next.Status, note)
	var storeErr error
	if len(wakes) == 0 {
		// Intermediate failures are retried by the scheduler tick. Do not
		// wake it from the commit while a local view is being regenerated.
		storeErr = c.commitLocked(note, next)
	} else {
		storeErr = c.commitWakesLocked(note, []*queueItem{next}, wakes)
	}
	if storeErr != nil {
		slog.Warn("queue forced stop outcome not persisted", "item_id", req.ItemID, "error", storeErr)
		return
	}
	wakeScheduler = accepted || next.TakeoverStopFailures == takeoverStopRetryLimit
	if next.TakeoverStopFailures == takeoverStopRetryLimit {
		slog.Warn("queue takeover stop retry limit reached", "item_id", req.ItemID, "turn_id", req.TurnID, "error", err)
	}
}

func sameQueueSource(a, b *queueSource) bool {
	return queueTargetValid(a) && queueTargetValid(b) &&
		a.Instance == b.Instance && a.Project == b.Project && a.SessionKey == b.SessionKey
}

func (c *queueCenter) restoreSuperseded(id string, source queueSource, reason string) (int, error) {
	views := c.views()
	c.mu.Lock()
	defer c.mu.Unlock()
	it := c.items[id]
	if it == nil {
		return http.StatusNotFound, errors.New("queue order not found")
	}
	if !sameQueueSource(&source, it.Source) {
		return http.StatusForbidden, errors.New("only the recorded source may restore this order")
	}
	if it.Status != queueStatusCancelled || it.SupersededBy == "" || reason == "" || it.Executor == nil {
		return http.StatusConflict, errors.New("restore requires an assigned superseded order and a reason")
	}
	view := views[it.Instance]
	if row, ok := view.session(it.Project, it.SessionKey); !view.Reachable || !ok || row.ItemID == it.ID || c.inflight[id] {
		return http.StatusConflict, errors.New("wait until the original execution has stopped")
	}
	next := it.clone()
	next.Status, next.SupersededBy, next.Reason = queueStatusQueued, "", ""
	next.LastError = ""
	next.TakeoverStopFailures, next.TakeoverStopAccepted = 0, false
	next.DispatchedAt, next.StartedAt, next.ExecutionStartedAt, next.FinishedAt = nil, nil, nil, nil
	next.Attempt, next.TurnID = "", ""
	next.RetryHeld = false
	if err := c.validateWaitsLocked(next.ID, next.WaitsOn); err != nil {
		return http.StatusConflict, err
	}
	if err := c.validateLinearOrderLocked(next.ID, next.WaitsOn, next.LinearOrder); err != nil {
		return http.StatusConflict, err
	}
	if err := next.validateStageEvidence(); err != nil {
		return http.StatusConflict, err
	}
	if err := c.validateStageOrderLocked(next); err != nil {
		return http.StatusConflict, err
	}
	next.note(c.now(), next.Status, "supersession reversed: "+reason)
	prevByID := map[string]*queueItem{next.ID: it}
	wakes := c.queueDAGEffectsLocked(prevByID, []*queueItem{next}, nil, views)
	var err error
	if len(wakes) > 0 {
		err = c.commitWakesLocked("order restored", []*queueItem{next}, wakes)
	} else {
		err = c.commitLocked("order restored", next)
		if err == nil {
			c.signal()
		}
	}
	if err != nil {
		return http.StatusServiceUnavailable, err
	}
	return http.StatusOK, nil
}

// The dispatch snapshot covers a contiguous prefix. A live append is only
// offered once each earlier live append was successfully sent to this turn.
// A receipt can race the current RPC response, so include that offer when
// checking a receipt, but require a confirmed send before the next live offer.
func (it *queueItem) appendOfferedThrough(requireConfirmation bool) int {
	through := it.DispatchAppendThrough
	for _, record := range it.Steers {
		if record.Number <= through || record.Kind == queueAppendTakeover {
			continue
		}
		if !record.Offered || record.Attempt != it.Attempt || record.TurnID != it.TurnID ||
			(requireConfirmation && record.State != queueSteerInjected) {
			break
		}
		through = record.Number
	}
	return through
}

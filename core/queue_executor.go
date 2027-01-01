package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type queueTurnRequest struct {
	ItemID         string        `json:"item_id"`
	Attempt        string        `json:"attempt,omitempty"`
	Project        string        `json:"project"`
	SessionKey     string        `json:"session_key"`
	NewSession     bool          `json:"new_session"`
	Prompt         string        `json:"prompt"`
	Visible        bool          `json:"visible,omitempty"`
	Mute           bool          `json:"mute,omitempty"`
	DispatchPrompt string        `json:"dispatch_prompt,omitempty"`
	StallAfter     time.Duration `json:"stall_after_ns,omitempty"`
}

type queueTurnReport struct {
	TurnID         string            `json:"turn_id"`
	Attempt        string            `json:"attempt,omitempty"`
	FirstLine      string            `json:"first_line,omitempty"`
	StartedAt      time.Time         `json:"started_at"`
	Status         string            `json:"status,omitempty"`
	Reason         string            `json:"reason,omitempty"`
	Tail           string            `json:"tail,omitempty"`
	ReplyMessageID string            `json:"reply_message_id,omitempty"`
	QueueReceipt   *queueTurnReceipt `json:"queue_receipt,omitempty"`
}

type queueTurnObservation struct {
	once        sync.Once
	mu          sync.Mutex
	replyID     string
	ended       chan queueTurnReport
	lastEventAt time.Time
	stallAfter  time.Duration
	stopStarted bool
	manualStop  bool
	finished    bool
}

func (o *queueTurnObservation) recordEvent(at time.Time) {
	o.mu.Lock()
	// Stops compare the wire timestamp. A late event or a clock rollback
	// must invalidate the previous snapshot even at the same clock tick.
	at = at.Round(0)
	if !at.After(o.lastEventAt) {
		at = o.lastEventAt.Round(0).Add(time.Nanosecond)
	}
	o.lastEventAt = at
	o.mu.Unlock()
}

func (o *queueTurnObservation) recordReplyID(id string) {
	o.mu.Lock()
	o.replyID = id
	o.mu.Unlock()
}

// The existing wire fields carry this outcome. Upgrade and verify the center
// first: older centers automatically retry unread appends on this report.
// Before rolling back the center, disable executor guards and drain in-flight reports.
const queueReasonToolStepLimit = "tool_step_limit"

// Upgrade the center before executors. Older centers read this as a failure
// and return the order to the pending list. The report schema is unchanged.
const queueReasonManualStop = "manual_stop"

func (o *queueTurnObservation) markManualStop() {
	o.mu.Lock()
	if !o.finished {
		o.manualStop = true
	}
	o.mu.Unlock()
}

// queueFinishStatus classifies the full (untruncated) turn reply on the executor.
func queueFinishStatus(status, reason, content string) (string, string) {
	if status != queueReportDone {
		return status, reason
	}
	if stripped, ok := stripTrailingSilent(content); ok {
		content = stripped
	}
	content = strings.TrimSpace(content)
	if isStandaloneQuotaError(content) {
		if reason = strings.TrimSpace(reason); reason != "" {
			return queueReportFailed, queueReasonQuotaExceeded + ": " + reason
		}
		return queueReportFailed, queueReasonQuotaExceeded
	}
	return queueFinishStatusEmpty(status, reason, content)
}

// queueFinishStatusCenter validates completion reports from older executors on
// the center side without running standalone-quota heuristics on truncated tails.
func queueFinishStatusCenter(status, reason, tail string) (string, string) {
	if status != queueReportDone {
		return status, reason
	}
	if stripped, ok := stripTrailingSilent(tail); ok {
		tail = stripped
	}
	return queueFinishStatusEmpty(status, reason, strings.TrimSpace(tail))
}

func queueFinishStatusEmpty(status, reason, content string) (string, string) {
	if content != "" && !isSilentReply(content) {
		placeholder := false
		for _, translated := range messages[MsgEmptyResponse] {
			if strings.EqualFold(content, translated) {
				placeholder = true
				break
			}
		}
		if !placeholder {
			return status, reason
		}
	}
	if reason = strings.TrimSpace(reason); reason != "" {
		return queueReportFailed, "empty_response: " + reason
	}
	return queueReportFailed, "empty_response"
}

func (o *queueTurnObservation) finish(status, reason, content string) {
	o.once.Do(func() {
		o.mu.Lock()
		id := o.replyID
		o.finished = true
		manualStop := o.manualStop
		o.mu.Unlock()
		status, reason := queueFinishStatus(status, reason, content)
		if manualStop {
			status, reason, content = queueReportFailed, queueReasonManualStop, ""
		}
		firstLine, _, _ := strings.Cut(content, "\n")
		if !strings.HasPrefix(firstLine, "【阻塞】") {
			firstLine = ""
		}
		o.ended <- queueTurnReport{Status: status, Reason: reason, Tail: finalReplyTail(content),
			FirstLine: strings.TrimSuffix(firstLine, "\r"), ReplyMessageID: id, QueueReceipt: parseQueueReceipt(content)}
	})
}

// QueueReplyTracking is optional. It records the ID returned by the platform
// when a queued turn delivers a reply.
type QueueReplyTracking interface {
	WithQueueReplyTracking(replyCtx any, record func(string)) any
}

type queueExecution struct {
	request     queueTurnRequest
	start       queueTurnReport
	observation *queueTurnObservation
	engine      *Engine
	key         string // guarded by observation.mu
	runDone     chan struct{}
	stopDone    chan struct{}
	steered     map[string]struct{} // guarded by interactiveState.mu
}

type queueTurnReporter func(context.Context, string, string, queueTurnReport) error

type queueExecutor struct {
	api    *APIServer
	ctx    context.Context
	report queueTurnReporter
	halt   func(string) (bool, error)
	mu     sync.Mutex
	items  map[string]*queueExecution
}

func newQueueExecutor(api *APIServer, ctx context.Context, report queueTurnReporter) *queueExecutor {
	return &queueExecutor{api: api, ctx: ctx, report: report, halt: queueGroupHalted, items: make(map[string]*queueExecution)}
}

func queueGroupHalted(sessionKey string) (bool, error) {
	platform, chat, _ := ParseSessionKey(sessionKey)
	if platform != "feishu" || !strings.HasPrefix(chat, "oc_") || len(chat) != 35 ||
		strings.Trim(chat[3:], "0123456789abcdef") != "" {
		return false, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return false, err
	}
	_, err = os.Stat(filepath.Join(home, "agent-share", "state", "halt", chat+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (x *queueExecutor) applySessions(instance string, rows []queueSession) []queueSession {
	x.mu.Lock()
	defer x.mu.Unlock()
	rowIndex := make(map[[2]string]int, len(rows))
	for i, row := range rows {
		rowIndex[[2]string{row.Project, row.SessionKey}] = i
	}
	for _, active := range x.items {
		project, key := active.request.Project, active.request.SessionKey
		idx, ok := rowIndex[[2]string{project, key}]
		if !ok {
			// The logical session may have been removed while the executor
			// still owns the turn. Keep that turn visible in the snapshot.
			idx = len(rows)
			rows = append(rows, queueSession{Instance: instance, Project: project, SessionKey: key, State: "starting"})
			rowIndex[[2]string{project, key}] = idx
		}
		row := &rows[idx]
		startedAt := active.start.StartedAt
		active.observation.mu.Lock()
		lastEvent := active.observation.lastEventAt
		row.StopStarted = active.observation.stopStarted
		row.Attempt, row.Finished = active.request.Attempt, active.observation.finished
		active.observation.mu.Unlock()
		row.ItemID, row.TurnStartedAt = active.request.ItemID, &startedAt
		row.LastEventAt, row.TurnID = &lastEvent, active.start.TurnID
		if row.State == "idle" || row.State == "starting" {
			// Keep the item visible while its finished report waits for
			// a durable acknowledgement from the center.
			row.State, row.TurnSource = "busy", "center"
		}
	}
	return rows
}

func (x *queueExecutor) accept(req queueTurnRequest) (queueTurnReport, int, error) {
	if req.ItemID == "" || req.Project == "" || req.SessionKey == "" || strings.TrimSpace(req.Prompt) == "" {
		return queueTurnReport{}, http.StatusBadRequest, errors.New("item_id, project, session_key and prompt are required")
	}
	if err := x.ctx.Err(); err != nil {
		return queueTurnReport{}, http.StatusServiceUnavailable, errors.New("executor is stopping")
	}
	halted, err := x.halt(req.SessionKey)
	if err != nil {
		return queueTurnReport{}, http.StatusServiceUnavailable, errors.New("cannot check group stop marker")
	}
	if halted {
		return queueTurnReport{}, http.StatusLocked, errors.New("group is stopped")
	}
	x.api.mu.RLock()
	engine := x.api.engines[req.Project]
	x.api.mu.RUnlock()
	if engine == nil {
		return queueTurnReport{}, http.StatusNotFound, errors.New("session not found")
	}
	agent, manager := engine.sessionContextForKey(req.SessionKey)
	active := manager.LookupActive(req.SessionKey)
	if active == nil {
		return queueTurnReport{}, http.StatusNotFound, errors.New("session not found")
	}
	_, platform, replyCtx, err := engine.resolveOutboundSessionTarget(req.SessionKey, false)
	if err != nil {
		return queueTurnReport{}, http.StatusServiceUnavailable, errors.New("session reply target unavailable")
	}

	x.mu.Lock()
	defer x.mu.Unlock()
	if existing := x.items[req.ItemID]; existing != nil {
		if existing.request != req {
			return queueTurnReport{}, http.StatusConflict, errors.New("item id already assigned")
		}
		return existing.start, http.StatusAccepted, nil
	}
	for _, existing := range x.items {
		if req.Project == existing.request.Project && req.SessionKey == existing.request.SessionKey {
			return queueTurnReport{}, http.StatusConflict, errors.New("session is busy")
		}
	}
	if !active.TryLock() {
		return queueTurnReport{}, http.StatusConflict, errors.New("session is busy")
	}
	if req.StallAfter > 0 {
		// The center owns the stall threshold; adopt it for non-queue turns on this executor too.
		engine.queueStallAfter.Store(int64(req.StallAfter))
	}
	start := queueTurnReport{TurnID: "t_" + rand.Text(), Attempt: req.Attempt, StartedAt: time.Now()}
	entry := &queueExecution{
		request: req, start: start, engine: engine,
		observation: &queueTurnObservation{ended: make(chan queueTurnReport, 1), lastEventAt: start.StartedAt, stallAfter: req.StallAfter},
		runDone:     make(chan struct{}), stopDone: make(chan struct{}),
	}
	x.items[req.ItemID] = entry
	go x.run(engine, agent, manager, active, platform, replyCtx, entry)
	return start, http.StatusAccepted, nil
}

func (x *queueExecutor) run(engine *Engine, agent Agent, manager *SessionManager, active *Session, platform Platform, replyCtx any, entry *queueExecution) {
	req, observation := entry.request, entry.observation
	go x.reportTurn(entry)
	defer close(entry.runDone)
	defer observation.finish("failed", "error_or_interrupted", "")
	primaryKey := engine.interactiveKeyForSessionKey(req.SessionKey)
	workspace := strings.TrimSuffix(primaryKey, ":"+req.SessionKey)
	if workspace == primaryKey {
		workspace = ""
	}

	session := active
	turnKey := primaryKey
	if req.NewSession {
		session = manager.NewSideSession(req.SessionKey, "queue-"+req.ItemID)
		session.TryLock()
		turnKey = primaryKey + "#queue:" + session.ID
		defer func() {
			engine.cleanupInteractiveState(turnKey)
			if x.ctx.Err() != nil || engine.ctx.Err() != nil || manager.LookupActive(req.SessionKey) != active {
				active.Unlock()
				return
			}
			// Hand the held primary-session lock directly to the drain
			// goroutine so a new turn cannot overtake queued timers and
			// closing runDone does not wait for them.
			go engine.drainOrphanedQueue(active, manager, primaryKey, agent, workspace)
		}()
	}
	observation.mu.Lock()
	entry.key = turnKey
	observation.mu.Unlock()
	if req.Mute {
		platform = &mutePlatform{platform}
	}
	if req.Visible && !req.Mute {
		// Feishu resolves literal @names as well as native mention markup.
		plain := strings.NewReplacer("@", "＠", "<", "＜").Replace(req.Prompt)
		if err := platform.Send(engine.ctx, replyCtx, plain); err != nil {
			if isBotNotInChatError(err) {
				slog.Warn("queue prompt copy failed: bot not in chat", "item_id", req.ItemID, "error", err)
				session.Unlock()
				observation.finish(queueReportFailed, queueReasonBotNotInChat, err.Error())
				return
			}
			slog.Warn("queue prompt copy failed", "item_id", req.ItemID, "error", err)
		}
	}
	if tracker, ok := platform.(QueueReplyTracking); ok {
		replyCtx = tracker.WithQueueReplyTracking(replyCtx, observation.recordReplyID)
	}
	prompt := req.Prompt
	if req.DispatchPrompt != "" {
		prompt = req.DispatchPrompt
	}
	msg := &Message{
		SessionKey: req.SessionKey, Platform: platform.Name(), UserID: "center_queue",
		Content: prompt, ReplyCtx: replyCtx, queueItemID: req.ItemID, queueTurn: observation,
	}
	engine.processInteractiveMessageWith(platform, msg, session, agent, manager, turnKey, workspace, req.SessionKey)
}

func (x *queueExecutor) reportTurn(entry *queueExecution) {
	defer func() {
		x.mu.Lock()
		delete(x.items, entry.request.ItemID)
		x.mu.Unlock()
	}()

	itemID := entry.request.ItemID
	if !x.reportUntilAcknowledged(itemID, "started", entry.start) {
		return
	}
	select {
	case <-x.ctx.Done():
	case result := <-entry.observation.ended:
		result.TurnID, result.Attempt, result.StartedAt = entry.start.TurnID, entry.start.Attempt, entry.start.StartedAt
		entry.observation.mu.Lock()
		stopStarted := entry.observation.stopStarted
		entry.observation.mu.Unlock()
		if stopStarted {
			// A result can race a matched stop, even on success. Keep the
			// lane visible until both Close and the turn actually return.
			for _, done := range []<-chan struct{}{entry.stopDone, entry.runDone} {
				select {
				case <-x.ctx.Done():
					return
				case <-done:
				}
			}
		}
		x.reportUntilAcknowledged(itemID, "finished", result)
	}
}

func (x *queueExecutor) reportUntilAcknowledged(itemID, event string, body queueTurnReport) bool {
	delay := 250 * time.Millisecond
	for x.ctx.Err() == nil {
		err := x.report(x.ctx, itemID, event, body)
		if err == nil {
			return true
		}
		if gone := (queueReportGone{}); errors.As(err, &gone) {
			slog.Warn("queue report refused", "item_id", itemID, "event", event, "error", err)
			return false
		}
		if delay == 250*time.Millisecond {
			slog.Warn("queue report pending retry", "item_id", itemID, "event", event, "error", err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-x.ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		delay *= 2
		if delay > 15*time.Second {
			delay = 15 * time.Second
		}
	}
	return false
}

type queueStopRequest struct {
	ItemID      string    `json:"-"`
	Attempt     string    `json:"attempt"`
	TurnID      string    `json:"turn_id"`
	LastEventAt time.Time `json:"last_event_at"`
	Takeover    bool      `json:"takeover,omitempty"`
}

func (x *queueExecutor) stop(ctx context.Context, req queueStopRequest) (int, error) {
	x.mu.Lock()
	entry := x.items[req.ItemID]
	x.mu.Unlock()
	if entry == nil || req.Attempt == "" || entry.request.Attempt != req.Attempt ||
		req.TurnID == "" || entry.start.TurnID != req.TurnID {
		return http.StatusConflict, errQueueTurnChanged
	}
	halted := func() bool {
		if req.Takeover {
			return false
		}
		if x.halt == nil {
			return true
		}
		stopped, err := x.halt(entry.request.SessionKey)
		return err != nil || stopped
	}
	o := entry.observation
	matchesLocked := func() bool {
		return !o.finished && (req.Takeover || (!req.LastEventAt.IsZero() && o.lastEventAt.Equal(req.LastEventAt)))
	}
	o.mu.Lock()
	if !matchesLocked() {
		o.mu.Unlock()
		return http.StatusConflict, errQueueTurnChanged
	}
	if o.stopStarted {
		o.mu.Unlock()
		return http.StatusConflict, errQueueStopPending
	}
	key := entry.key
	o.mu.Unlock()
	if key == "" || halted() {
		return http.StatusConflict, errQueueTurnChanged
	}

	decision := make(chan error, 1)
	go func() {
		// Reserve the known route before the final marker check. No file
		// I/O under interactiveMu and no blocking lock between check and match.
		route := ""
		if !req.Takeover {
			route = entry.request.SessionKey
			if route == "" {
				decision <- errQueueTurnChanged
				return
			}
			release := entry.engine.reserveRotationLifecycle(route)
			defer release()
			if halted() {
				decision <- errQueueTurnChanged
				return
			}
		}
		checked := false
		entry.engine.stopMatchedInteractiveSession(key, true, func(state *interactiveState) bool {
			checked = true
			o.mu.Lock()
			defer o.mu.Unlock()
			if state == nil || ctx.Err() != nil || state.queueTurn != o || state.stopped || !matchesLocked() {
				decision <- errQueueTurnChanged
				return false
			}
			if o.stopStarted {
				decision <- errQueueStopPending
				return false
			}
			o.stopStarted = true
			// Seal and close this backend. CancelTurn could target the next
			// turn after the engine releases the match lock.
			state.markStoppedLocked()
			decision <- nil
			return true
		}, func() { close(entry.stopDone) }, true, route)
		if !checked {
			// Only the nonblocking route can skip the check on contention.
			if route != "" {
				decision <- errQueueSessionBusy
			} else {
				decision <- errQueueTurnChanged
			}
		}
	}()
	select {
	case err := <-decision:
		if err != nil {
			return http.StatusConflict, err
		}
		return http.StatusAccepted, nil
	case <-ctx.Done():
		return http.StatusGatewayTimeout, ctx.Err()
	}
}

func (p *queueRemote) stopTurn(ctx context.Context, req queueStopRequest) error {
	res, err := p.postJSON(ctx, "/x/turns/"+req.ItemID+"/stop", req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusAccepted:
		return nil
	case http.StatusConflict:
		var conflict struct{ Code, Error string }
		if err := json.NewDecoder(res.Body).Decode(&conflict); err == nil {
			switch {
			case conflict.Code == queueCodeSessionBusy:
				return errQueueSessionBusy
			case conflict.Error == errQueueStopPending.Error():
				return errQueueStopPending
			}
		}
		return errQueueTurnChanged
	default:
		return fmt.Errorf("executor returned HTTP %d", res.StatusCode)
	}
}

func (x *queueExecutor) serveTurns(w http.ResponseWriter, r *http.Request) {
	var request queueTurnRequest
	if !decodeQueueJSON(w, r, &request) {
		return
	}
	report, status, err := x.accept(request)
	if err != nil {
		queueHTTPError(w, status, err)
		return
	}
	apiJSON(w, status, report)
}

func decodeQueueJSON(w http.ResponseWriter, r *http.Request, body any) bool {
	path := ""
	if r.URL != nil {
		path = r.URL.Path
	}
	if r.ContentLength > queueBodyLimit {
		w.Header().Set("Connection", "close")
		slog.Warn("queue HTTP request body rejected", "method", r.Method, "path", path, "status", http.StatusRequestEntityTooLarge, "error", "content length exceeds limit")
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, queueBodyLimit)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		w.Header().Set("Connection", "close")
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			slog.Warn("queue HTTP request body rejected", "method", r.Method, "path", path, "status", http.StatusRequestEntityTooLarge, "error", err)
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return false
		}
		msg := "request body read interrupted"
		var netErr net.Error
		if (errors.As(err, &netErr) && netErr.Timeout()) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			msg = "request body read timeout"
		}
		slog.Warn("queue HTTP request body read failed", "method", r.Method, "path", path, "status", http.StatusRequestTimeout, "error", err)
		http.Error(w, msg, http.StatusRequestTimeout)
		return false
	}
	if err := json.NewDecoder(bytes.NewReader(data)).Decode(body); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return false
	}
	return true
}

func isQueueReportGoneStatus(status int) bool {
	return status >= http.StatusBadRequest && status < http.StatusInternalServerError &&
		status != http.StatusRequestTimeout && status != http.StatusTooManyRequests
}

func (p *queueRemote) postJSON(ctx context.Context, path string, value any) (*http.Response, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return p.client.Do(req)
}

func (p *queueRemote) reportTurn(ctx context.Context, itemID, event string, report queueTurnReport) error {
	res, err := p.postJSON(ctx, "/v1/turns/"+itemID+"/"+event, report)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return nil
	case isQueueReportGoneStatus(res.StatusCode):
		return queueReportGone{res.StatusCode}
	}
	return fmt.Errorf("center rejected report with HTTP %d", res.StatusCode)
}

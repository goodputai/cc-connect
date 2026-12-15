package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	queueSteerPending  = "pending"
	queueSteerInjected = "injected"
	queueSteerRejected = "rejected"
)

var errQueueNotRunning = errors.New("queue item has no running turn; enqueue a new item instead")

type queueSteerRequest struct {
	Key          string       `json:"idempotency_key"`
	Prompt       string       `json:"prompt"`
	Kind         string       `json:"kind,omitempty"`
	Source       *queueSource `json:"source,omitempty"`
	Replaces     []string     `json:"replaces,omitempty"`
	SupersededBy string       `json:"superseded_by,omitempty"`
}

type queueSteerRecord struct {
	queueSteerRequest
	Number  int       `json:"number,omitempty"`
	Offered bool      `json:"offered,omitempty"`
	Attempt string    `json:"attempt"`
	TurnID  string    `json:"turn_id"`
	At      time.Time `json:"at"`
	State   string    `json:"state"`
	Error   string    `json:"error,omitempty"`
}

type queueSteerTurnRequest struct {
	ItemID string `json:"-"`
	queueSteerRecord
}

func (c *queueCenter) steer(ctx context.Context, id string, req queueSteerRequest) (queueSteerRecord, int, error) {
	req.Key, req.Prompt = strings.TrimSpace(req.Key), strings.TrimSpace(req.Prompt)
	if req.Key == "" || len(req.Key) > 256 || req.Prompt == "" {
		return queueSteerRecord{}, http.StatusBadRequest, errors.New("idempotency_key (max 256 bytes) and prompt are required")
	}
	c.mu.Lock()
	it := c.items[id]
	if it == nil {
		c.mu.Unlock()
		return queueSteerRecord{}, http.StatusNotFound, errors.New("queue item not found")
	}
	idx := slices.IndexFunc(it.Steers, func(s queueSteerRecord) bool { return s.Key == req.Key })
	if idx >= 0 {
		previous := it.Steers[idx]
		if previous.Prompt != req.Prompt {
			c.mu.Unlock()
			return previous, http.StatusConflict, errors.New("append key already used for different text")
		}
		if previous.State == queueSteerInjected {
			c.mu.Unlock()
			return previous, http.StatusOK, nil
		}
		if previous.State == queueSteerRejected || previous.Attempt != it.Attempt || previous.TurnID != it.TurnID {
			c.mu.Unlock()
			return previous, http.StatusConflict, errQueueNotRunning
		}
	}
	if it.Status != queueStatusRunning || it.Executor == nil || it.Attempt == "" || it.TurnID == "" || c.steerTurn == nil {
		c.mu.Unlock()
		return queueSteerRecord{}, http.StatusConflict, errQueueNotRunning
	}
	instance := it.Executor.Instance
	var pending queueSteerRecord
	if idx < 0 {
		pending = queueSteerRecord{queueSteerRequest: req, Attempt: it.Attempt, TurnID: it.TurnID, At: c.now(), State: queueSteerPending}
		next := it.clone()
		next.Steers = append(next.Steers, pending)
		if err := c.commitLocked("append pending", next); err != nil {
			c.mu.Unlock()
			return queueSteerRecord{}, http.StatusInternalServerError, err
		}
	} else {
		pending = it.Steers[idx]
	}
	c.mu.Unlock()

	status, err := c.steerTurn(ctx, instance, queueSteerTurnRequest{ItemID: id, queueSteerRecord: pending})
	if err != nil && status != http.StatusConflict {
		// The executor may have accepted the append before the response was lost.
		// Preserve the pending record and retry only with the same key and turn.
		return pending, status, fmt.Errorf("append outcome unconfirmed; retry with the same idempotency_key: %w", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.items[id]
	if current == nil {
		return pending, http.StatusBadGateway, errQueueNotRunning
	}
	next := current.clone()
	idx = slices.IndexFunc(next.Steers, func(s queueSteerRecord) bool { return s.Key == req.Key })
	if idx < 0 {
		return pending, http.StatusBadGateway, errQueueNotRunning
	}
	if next.Steers[idx].State == queueSteerInjected {
		return next.Steers[idx], http.StatusOK, nil
	}
	result := &next.Steers[idx]
	if next.Status != queueStatusRunning || next.Executor == nil || next.Executor.Instance != instance ||
		next.Attempt != pending.Attempt || next.TurnID != pending.TurnID || result.State != queueSteerPending ||
		result.Attempt != pending.Attempt || result.TurnID != pending.TurnID || result.Prompt != pending.Prompt {
		return *result, http.StatusConflict, errQueueNotRunning
	}
	result.State = queueSteerInjected
	if err != nil {
		result.State, result.Error = queueSteerRejected, err.Error()
	}
	if storeErr := c.commitLocked("append "+result.State, next); storeErr != nil {
		return pending, http.StatusInternalServerError, storeErr
	}
	return *result, status, err
}

// Results live through the final report even when a side session has
// already been removed. Closing ready publishes both fields to all retries.
type steerResult struct {
	prompt string
	ready  chan struct{}
	status int
	err    error
}

func (x *queueExecutor) steer(ctx context.Context, req queueSteerTurnRequest) (int, error) {
	x.mu.Lock()
	entry := x.items[req.ItemID]
	x.mu.Unlock()
	if entry == nil || req.Attempt != entry.request.Attempt || req.TurnID != entry.start.TurnID {
		// An earlier attempt may already have written this key. A 409
		// would turn an unconfirmed write into a definite refusal.
		return http.StatusBadGateway, errQueueNotRunning
	}
	if req.Key == "" || req.Attempt == "" || req.TurnID == "" || req.Prompt == "" {
		return http.StatusConflict, errQueueNotRunning
	}
	entry.steerMu.Lock()
	if prev := entry.steered[req.Key]; prev != nil {
		entry.steerMu.Unlock()
		if prev.prompt != req.Prompt {
			return http.StatusConflict, errors.New("steer key reused for different prompt")
		}
		select {
		case <-ctx.Done():
			return http.StatusGatewayTimeout, ctx.Err()
		case <-prev.ready:
			return prev.status, prev.err
		}
	}
	if entry.steered == nil {
		entry.steered = make(map[string]*steerResult)
	}
	r := &steerResult{prompt: req.Prompt, ready: make(chan struct{})}
	entry.steered[req.Key] = r
	entry.steerMu.Unlock()
	r.status, r.err = entry.sendSteer(ctx, req)
	entry.steerMu.Lock()
	if r.status == http.StatusGatewayTimeout {
		delete(entry.steered, req.Key)
	}
	close(r.ready)
	entry.steerMu.Unlock()
	return r.status, r.err
}

func (entry *queueExecution) sendSteer(ctx context.Context, req queueSteerTurnRequest) (int, error) {
	o := entry.observation
	o.mu.Lock()
	key := entry.key
	o.mu.Unlock()
	if key == "" {
		return http.StatusConflict, errQueueNotRunning
	}
	engine := entry.engine
	engine.interactiveMu.Lock()
	state := engine.interactiveStates[key]
	engine.interactiveMu.Unlock()
	if state == nil {
		return http.StatusConflict, errQueueNotRunning
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	o.mu.Lock()
	finished := o.finished || o.stopStarted
	o.mu.Unlock()
	if ctx.Err() != nil {
		return http.StatusGatewayTimeout, ctx.Err()
	}
	if state.queueTurn != o || finished || !state.midTurnReady {
		return http.StatusConflict, errQueueNotRunning
	}
	status, err := injectIntoStateLocked(state, req.Prompt, req.Key, nil, nil)
	if err != nil {
		var uncertain interface{ DeliveryUncertain() bool }
		if errors.As(err, &uncertain) && uncertain.DeliveryUncertain() {
			return http.StatusBadGateway, err
		}
		// Mid-turn transports can reject because the agent already moved to a
		// different turn. The queue never falls through to foreground Send.
		return http.StatusConflict, err
	}
	if status != InjectInjected {
		return http.StatusConflict, errQueueNotRunning
	}
	return http.StatusOK, nil
}

func (p *queueRemote) steerTurn(ctx context.Context, req queueSteerTurnRequest) (int, error) {
	res, err := p.postJSON(ctx, "/x/turns/"+req.ItemID+"/steer", req)
	if err != nil {
		return http.StatusBadGateway, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusOK {
		return http.StatusOK, nil
	}
	if res.StatusCode == http.StatusConflict {
		var response struct{ Error string }
		if json.NewDecoder(res.Body).Decode(&response) == nil && response.Error != "" {
			return http.StatusConflict, errors.New(response.Error)
		}
		return http.StatusConflict, errQueueNotRunning
	}
	return http.StatusBadGateway, fmt.Errorf("executor returned HTTP %d", res.StatusCode)
}

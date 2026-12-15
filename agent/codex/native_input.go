package codex

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/chenhg5/cc-connect/core"
	"strings"
	"time"
)

// All transitions are serialized with response removal by pendingMu. The
// reader never waits for the engine to drain Events or for Write to return.
type nativeStart struct {
	s                                  *appServerSession
	ready                              chan struct{}
	err                                error
	settled, writing, confirmed, first bool
	turn, goal, evidence, previousGoal string
	timer                              *time.Timer
	target                             *core.DeferredTarget
}

func (t *nativeStart) Ready() <-chan struct{} { return t.ready }
func (t *nativeStart) Outcome() error         { <-t.ready; return t.err }
func (t *nativeStart) Send(p, id string, images []core.ImageAttachment, files []core.FileAttachment) error {
	err := t.s.sendInput(p, id, images, files, t)
	t.afterSend(err)
	return err
}
func (t *nativeStart) SetGoal(objective string) (core.GoalInfo, error) {
	info, err := t.s.setGoalInput(objective, t)
	t.afterSend(err)
	return info, err
}
func (t *nativeStart) afterSend(err error) {
	if err != nil {
		t.s.pendingMu.Lock()
		t.decideLocked(err, t.writing)
		t.s.pendingMu.Unlock()
	}
	t.s.notifyWorkStateChanged()
}

func (s *appServerSession) AcknowledgeNative(count uint64) {
	s.pendingMu.Lock()
	if count > s.acknowledged {
		s.acknowledged = count
	}
	s.pendingMu.Unlock()
	s.signalDeferredMessages()
}
func (s *appServerSession) ReserveInput(acked uint64) (core.NativeInput, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	if len(s.messageQueue) != 0 || s.queueInFlight != 0 {
		return nil, errTurnBusy
	}
	t, err := s.reserveLocked(acked, nil)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// The worker already owns the head of the FIFO. It can send attachments
// and watchdog messages between turns of an active goal.
func (s *appServerSession) reserveLocked(acked uint64, target *core.DeferredTarget) (*nativeStart, error) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.sealed || s.transportEnded || s.closing || !s.alive.Load() || s.ctx != nil && s.ctx.Err() != nil {
		return nil, context.Canceled
	}
	if s.ticket != nil || s.startPendingLocked() {
		return nil, errTurnBusy
	}
	goal := s.GetGoal()
	if target == nil && goal.Active() {
		return nil, errTurnBusy
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if target != nil {
		acked = s.acknowledged
	}
	if s.currentTurn != "" || s.turnCompletions != acked {
		return nil, errTurnBusy
	}
	s.eventMu.Lock()
	defer s.eventMu.Unlock()
	if s.deliveryClosed || s.deliverySealed || s.deliveryDone != nil || len(s.events) > 0 || len(s.overflow) > 0 {
		return nil, errTurnBusy
	}
	t := &nativeStart{s: s, ready: make(chan struct{}), first: !s.resumed && s.turnSequence == 0, previousGoal: goal.Objective, target: target}
	s.ticket = t
	s.paused = true
	return t, nil
}

func (t *nativeStart) Release() {
	s := t.s
	s.pendingMu.Lock()
	if s.ticket == t {
		t.decideLocked(context.Canceled, t.writing)
		s.ticket = nil
		// A pre-write successor can only leave the FIFO after the old
		// reader has stopped. Release is the handoff barrier in that case.
		s.eventMu.Lock()
		if s.paused {
			s.paused = false
			s.startOverflowLocked()
			s.closeSealedEventsLocked()
		}
		s.eventMu.Unlock()
	}
	s.pendingMu.Unlock()
	s.signalDeferredMessages()
}

// On explicit refusal a competing native turn stays in the original FIFO.
// Uncertain attribution instead quarantines the stream before waking anyone.
func (t *nativeStart) decideLocked(err error, quarantine bool) {
	if t.settled {
		return
	}
	t.err, t.settled = err, true
	if t.timer != nil {
		t.timer.Stop()
	}
	s := t.s
	if quarantine {
		s.sealed = true
	}
	s.eventMu.Lock()
	if quarantine {
		s.quarantined = true
		s.overflow = nil
		s.batchTarget = nil
	} else if err == nil && t.target != nil {
		s.batchTarget = t.target
		for i := range s.overflow {
			s.overflow[i].DeferredTarget = s.batchTarget
			if s.overflow[i].Done {
				s.batchTarget = nil
			}
		}
	}
	if err == nil || quarantine || t.writing {
		s.paused = false
	}
	s.startOverflowLocked()
	s.closeSealedEventsLocked()
	s.eventMu.Unlock()
	close(t.ready)
	if quarantine && !s.transportEnded {
		go s.stopTransport(err)
	}
}

func (t *nativeStart) maybeGoalLocked() {
	if t.settled || !t.confirmed || t.turn == "" {
		return
	}
	if t.first || (t.evidence == t.turn && t.previousGoal != t.goal) {
		t.decideLocked(nil, false)
	}
}
func (t *nativeStart) startedLocked(id string) {
	if t.settled {
		return
	}
	if !t.writing {
		t.decideLocked(errTurnBusy, false)
		return
	}
	if t.turn != "" && t.turn != id {
		t.decideLocked(errors.New("codex: ambiguous native start"), true)
		return
	}
	t.turn = id
	t.maybeGoalLocked()
}
func (t *nativeStart) responseLocked(req pendingRPC, resp *rpcResponseEnvelope) {
	if t.settled {
		return
	}
	if resp.Error != nil {
		t.decideLocked(errors.New(resp.Error.Message), false)
		return
	}
	if resp.failure != nil {
		t.decideLocked(resp.failure, true)
		return
	}
	if !t.writing {
		t.decideLocked(errors.New("codex response before write"), true)
		return
	}
	if req.start {
		var r turnStartResponse
		if json.Unmarshal(resp.Result, &r) != nil || r.Turn.ID == "" || t.turn != "" && t.turn != r.Turn.ID {
			t.decideLocked(errors.New("unconfirmed turn/start"), true)
			return
		}
		t.turn = r.Turn.ID
		t.decideLocked(nil, false)
		return
	}
	var r threadGoalSetResponse
	if json.Unmarshal(resp.Result, &r) != nil || r.Goal.Objective != t.goal || !strings.EqualFold(r.Goal.Status, "active") || !t.s.ownsThread(r.Goal.ThreadID) {
		resp.failure = errors.New("unconfirmed goal owner")
		t.decideLocked(resp.failure, true)
		return
	}
	t.confirmed = true
	t.maybeGoalLocked()
	if !t.settled {
		t.timer = time.AfterFunc(core.NativeGoalIdleTimeout, func() {
			t.s.pendingMu.Lock()
			t.decideLocked(errors.New("codex goal start was not confirmed"), true)
			t.s.pendingMu.Unlock()
		})
	}
}

func (s *appServerSession) cancelGoalStart() {
	s.pendingMu.Lock()
	if t := s.ticket; t != nil && t.goal != "" && !t.settled {
		t.decideLocked(context.Canceled, t.writing)
	}
	s.pendingMu.Unlock()
}

// Bind in the single read loop. This covers a response immediately followed
// by notifications in the same read as well as frames preceding the response.
func (s *appServerSession) bindThread(method, resume string, result json.RawMessage) error {
	var r threadStartResponse
	if json.Unmarshal(result, &r) != nil || r.Thread.ID == "" || method == "thread/resume" && r.Thread.ID != resume {
		return errors.New("invalid initialized thread identity")
	}
	s.pendingMu.Lock()
	s.resumed = method == "thread/resume"
	s.threadID.Store(r.Thread.ID)
	s.pendingMu.Unlock()
	for _, f := range s.early {
		s.handleNotification(f.Method, f.Params)
	}
	s.early = nil
	s.earlyBytes = 0
	return nil
}

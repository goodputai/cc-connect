package codex

import (
	"context"
	"errors"
	"log/slog"

	"github.com/chenhg5/cc-connect/core"
)

// A turn can complete on the wire before its start response. Keep the RPC
// error for its caller without letting it supersede the native terminal event.
type completedTurnError struct{ error }

func (completedTurnError) TurnCompleted() bool { return true }
func (e completedTurnError) Unwrap() error     { return e.error }

type acceptedTurnError struct{ error }

func (acceptedTurnError) TurnAccepted() bool { return true }
func (e acceptedTurnError) Unwrap() error    { return e.error }

// Preserve the disposition of this ID after it leaves the pending table.
// Later changes to the transport must not rewrite a settled batch.
type settledRPCError struct {
	error
	canceled bool
}

func (e settledRPCError) Unwrap() error { return e.error }

// A lost acknowledgement is not a refusal. Neither the engine nor the
// deferred worker can safely send the same text to another turn.
type uncertainDelivery struct{ error }

func (uncertainDelivery) DeliveryUncertain() bool { return true }
func (e uncertainDelivery) Unwrap() error         { return e.error }

// SealForRotation is the last admission check before closing this adapter.
// Preserve the source if native work arrived during candidate preparation.
func (s *appServerSession) SealForRotation(acked uint64) bool {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	completed, running := s.NativeTurnProgress()
	if s.ticket != nil || running || completed > acked || len(s.messageQueue) > 0 || s.queueInFlight > 0 || s.startPendingLocked() || (s.alive.Load() && s.GetGoal().Active()) {
		return false
	}
	s.sealed = true
	return true
}

// TransportDone wakes a permission prompt independently of Events backpressure.
func (s *appServerSession) TransportDone() <-chan struct{} { return s.contextDone() }

func (s *appServerSession) TransportError() error {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	return s.transportErr
}

func (s *appServerSession) stopTransport(err error) { s.endTransport(err, 0, true) }

// The pending table arbitrates responses, request deadlines and disconnects.
// A nonzero id must still be pending to claim a timeout or failed Write.
// The worker, not this function, owns messages already removed for delivery.
func (s *appServerSession) endTransport(err error, id int64, fatal bool) {
	s.queueMu.Lock()
	s.pendingMu.Lock()
	_, pending := s.pending[id]
	if s.transportEnded || (id != 0 && !pending) {
		s.pendingMu.Unlock()
		s.queueMu.Unlock()
		return
	}
	var waiting []*deferredMessage
	canceled := errors.Is(err, context.Canceled) || s.ctx != nil && s.ctx.Err() != nil
	if fatal {
		s.transportEnded = true
		if t := s.ticket; t != nil {
			t.decideLocked(err, t.writing)
		}
		s.closing = canceled
		if !canceled {
			s.transportErr = err
		}
		s.alive.Store(false)
		waiting, s.messageQueue = s.messageQueue, nil
		s.stopDeferredWatchdogLocked()
	}
	for key, req := range s.pending {
		if fatal || key == id {
			delete(s.pending, key)
			req.ch <- rpcResponseEnvelope{ID: key, failure: err, completed: req.ticket == nil && req.completed, canceled: canceled}
		}
	}
	s.pendingMu.Unlock()
	s.queueMu.Unlock()
	if !fatal {
		return
	}

	// No engine callback, process I/O, or wait under queueMu/pendingMu.
	s.abortTransport()
	s.rejectPendingApprovals(err)
	if s.stdout == nil {
		s.sealTransportEvents()
	}
	if len(waiting) > 0 {
		if canceled {
			slog.Info("codex deferred messages discarded", "count", len(waiting), "reason", "session close/restart")
		}
		// Caller can own queueDeliveryMu. Notify can itself clear or close.
		go func() {
			s.notifyWorkStateChanged()
			for _, m := range waiting {
				if m.Notify == nil {
					continue
				}
				if canceled {
					m.Notify(core.DeferredCanceled, nil)
				} else {
					m.Notify("", err)
				}
			}
		}()
	}
}

// readLoop is the only producer of native terminal events. Stop accepts no
// more frames, but allow any already committed frame to finish emitting.
// Only an explicit Close may interrupt a blocked overflow sender.
func (s *appServerSession) sealTransportEvents() {
	if err := s.TransportError(); err != nil && s.GoalTurnRunning() {
		s.emitError(err)
	}
	s.eventMu.Lock()
	s.deliverySealed = true
	s.closeSealedEventsLocked()
	s.eventMu.Unlock()
}

func (s *appServerSession) closeSealedEventsLocked() {
	if !s.paused && s.deliverySealed && !s.deliveryClosed && s.deliveryDone == nil {
		s.deliveryClosed = true
		if s.events != nil {
			close(s.events)
		}
	}
}

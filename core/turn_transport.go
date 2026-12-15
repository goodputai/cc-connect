package core

import (
	"context"
	"errors"
	"log/slog"
)

// A transport can stop accepting input before its ordered Events stream
// finishes draining. The first signal can unblock an unanswered permission
// even if permission events themselves are blocking the delivery worker.
type turnTransport interface {
	TransportDone() <-chan struct{}
	TransportError() error
}

func transportDone(as AgentSession) <-chan struct{} {
	if t, ok := as.(turnTransport); ok {
		return t.TransportDone()
	}
	return nil
}
func transportFailure(as AgentSession) error {
	if t, ok := as.(turnTransport); ok {
		return t.TransportError()
	}
	return nil
}
func transportStopped(as AgentSession) bool {
	select {
	case <-transportDone(as):
		return true
	default:
		return false
	}
}

func canReadTurnEvents(as AgentSession) bool {
	return as != nil && (as.Alive() || transportFailure(as) != nil)
}

func normalizeTurnSend(err error) error {
	var completed interface{ TurnCompleted() bool }
	if errors.As(err, &completed) && completed.TurnCompleted() {
		slog.Warn("turn completed before start acknowledgement failed")
		return nil
	}
	var accepted interface{ TurnAccepted() bool }
	if errors.As(err, &accepted) && accepted.TurnAccepted() {
		slog.Warn("native turn started before acknowledgement failed")
		return nil
	}
	return err
}

// Failure to persist the receipt does not undo an accepted input. Keep
// collecting its terminal event but never mark delivery safe for rotation.
type inputReceiptError struct{ error }

func (e inputReceiptError) Unwrap() error { return e.error }

func recordInputReceipt(sm *SessionManager, session *Session, err error) error {
	err = normalizeTurnSend(err)
	if first := session.FirstInput(); first != nil && first.State == "in_flight" {
		receipt := "accepted"
		if err != nil {
			receipt = "uncertain"
		}
		if saveErr := sm.SetFirstInputState(session, receipt); saveErr != nil {
			slog.Error("rotation outbox receipt failed", "session", session.ID, "error", saveErr)
			if err == nil {
				return inputReceiptError{saveErr}
			}
		}
	}
	return err
}

// Called by the foreground owner before changing replyCtx or releasing the
// session. A dead adapter may already have committed a native successor.
func (e *Engine) drainFailedTransport(state *interactiveState, as AgentSession, session *Session, sm *SessionManager, key, workspace string) bool {
	err := transportFailure(as)
	if err == nil {
		return false
	}
	state.mu.Lock()
	current := !state.stopped && state.agentSession == as
	watcher := state.topicWork
	target := sendTarget{platform: state.platform, replyCtx: state.replyCtx}
	state.mu.Unlock()
	if !current || e.ctx.Err() != nil {
		return true
	}
	e.notifyDroppedQueuedMessages(state, err)
	e.consumeBackgroundEvents(e.ctx, state, as, session, sm, key, workspace, true, target, watcher)
	return true
}

func (state *interactiveState) finishPermission(p *pendingPermission) {
	state.mu.Lock()
	if state.pending == p {
		state.pending = nil
	}
	state.mu.Unlock()
	p.resolve()
}

func (state *interactiveState) waitPermission(ctx context.Context, p *pendingPermission, stop <-chan struct{}) {
	select {
	case <-p.Resolved:
		return
	case <-retiredSignal(p.lease):
	case <-transportDone(p.backend):
	case <-ctx.Done():
	case <-stop:
	}
	state.finishPermission(p)
}

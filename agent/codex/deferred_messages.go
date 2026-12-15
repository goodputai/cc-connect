package codex

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

const (
	maxDeferredMessages         = 64
	deferredIdleWatchdogTimeout = core.NativeGoalIdleTimeout
)

type deferredMessage struct {
	core.DeferredMessage
	lastAttempt     uint64
	afterCompletion uint64
	epoch           uint64
	enqueuedAt      time.Time
}

var _ core.DeferredMessageSender = (*appServerSession)(nil)

func (s *appServerSession) PendingMidTurnMessages() int {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	return len(s.messageQueue) + s.queueInFlight
}

func (s *appServerSession) EnqueueMidTurn(m core.DeferredMessage) error {
	s.stateMu.Lock()
	seq, ended := s.turnSequence, s.turnCompletions
	s.stateMu.Unlock()
	s.queueMu.Lock()
	enqueued := false
	defer func() {
		s.queueMu.Unlock()
		if enqueued {
			s.notifyWorkStateChanged()
		}
	}()
	s.pendingMu.Lock()
	sealed := s.sealed
	s.pendingMu.Unlock()
	if sealed || !s.alive.Load() {
		return fmt.Errorf("codex: session is closed")
	}
	if len(s.messageQueue)+s.queueInFlight >= maxDeferredMessages {
		return fmt.Errorf("codex: deferred message queue is full (%d)", maxDeferredMessages)
	}
	q := &deferredMessage{DeferredMessage: m, afterCompletion: ended, epoch: s.queueEpoch, enqueuedAt: time.Now()}
	if m.Attempted {
		q.lastAttempt = seq
	}
	s.messageQueue = append(s.messageQueue, q)
	enqueued = true
	if s.queueWake == nil {
		s.queueWake = make(chan struct{}, 1)
		s.wg.Add(1)
		go s.runDeferredMessages()
	}
	slog.Info("codex message queued", "msg_id", m.MessageID, "depth", len(s.messageQueue), "attachments", len(m.Images)+len(m.Files))
	select {
	case s.queueWake <- struct{}{}:
	default:
	}
	return nil
}

func (s *appServerSession) signalDeferredMessages() {
	s.queueMu.Lock()
	wake := s.queueWake
	s.queueMu.Unlock()
	if wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (s *appServerSession) ClearMidTurnMessages() int { return s.clearDeferredMessages("command") }
func (s *appServerSession) clearDeferredMessages(reason string) int {
	n, notify := s.takeDeferred(reason, false)
	notify()
	return n
}
func (s *appServerSession) CancelQueuedGoals() (int, func()) {
	return s.takeDeferred("goal clear", true)
}
func (s *appServerSession) takeDeferred(reason string, goals bool) (int, func()) {
	// Let an in-flight RPC settle before clearing. Otherwise its fallback
	// SetGoal could land after /goal clear and resurrect the canceled work.
	s.queueDeliveryMu.Lock()
	s.queueMu.Lock()
	pending := s.messageQueue
	s.messageQueue = nil
	s.queueEpoch++
	s.stopDeferredWatchdogLocked()
	attempts, misses := s.queueAttempts, s.queueMisses
	s.queueMu.Unlock()
	if goals {
		s.cancelGoalStart()
	}
	s.queueDeliveryMu.Unlock()
	return len(pending), func() {
		s.notifyWorkStateChanged()
		s.signalDeferredMessages()
		if len(pending) > 0 {
			slog.Info("codex deferred messages discarded", "count", len(pending), "reason", reason, "steer_attempts", attempts, "steer_misses", misses)
		}
		for _, m := range pending {
			if m.Notify != nil {
				m.Notify(core.DeferredCanceled, nil)
			}
		}
	}
}

func (s *appServerSession) runDeferredMessages() {
	defer s.wg.Done()
	defer s.stopDeferredWatchdog()
	for {
		s.queueMu.Lock()
		var watchdog <-chan time.Time
		if s.queueWatchdog != nil {
			watchdog = s.queueWatchdog.C
		}
		s.queueMu.Unlock()
		select {
		case <-s.ctx.Done():
			return
		case <-s.queueWake:
		case <-watchdog:
		}
		for s.deliverDeferredHead() {
		}
		s.armDeferredWatchdog()
	}
}

// The queue worker owns a single reusable timer. Clearing/starting a turn can
// stop it synchronously; the buffered wake then makes the worker reevaluate.
func (s *appServerSession) stopDeferredWatchdogLocked() {
	if s.queueWatchdog != nil {
		s.queueWatchdog.Stop()
	}
}

func (s *appServerSession) stopDeferredWatchdog() {
	s.queueMu.Lock()
	s.stopDeferredWatchdogLocked()
	s.queueMu.Unlock()
}

func deferredIdleSince(head *deferredMessage, completed time.Time) time.Time {
	if completed.After(head.enqueuedAt) {
		return completed
	}
	return head.enqueuedAt
}

func (s *appServerSession) deferredStartBlocked(head *deferredMessage) bool {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	completed, _ := s.NativeTurnProgress()
	return s.startPendingLocked() || s.ticket != nil || head.Target != nil && completed != s.acknowledged
}

func (s *appServerSession) armDeferredWatchdog() {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.stateMu.Lock()
	turn, completed := s.currentTurn, s.lastTurnCompletedAt
	s.stateMu.Unlock()
	if len(s.messageQueue) == 0 || turn != "" || s.deferredStartBlocked(s.messageQueue[0]) || !s.GetGoal().Active() || !s.alive.Load() {
		s.stopDeferredWatchdogLocked()
		return
	}
	wait := time.Until(deferredIdleSince(s.messageQueue[0], completed).Add(deferredIdleWatchdogTimeout))
	if s.queueWatchdog == nil {
		s.queueWatchdog = time.NewTimer(wait)
	} else {
		s.queueWatchdog.Reset(wait)
	}
}

// deliverDeferredHead never blocks the RPC reader. Each failed steer is tried
// at most once per turn/started generation; the head remains ahead of later
// messages. Terminal goals and attachment boundaries use ordinary Send.
func (s *appServerSession) deliverDeferredHead() bool {
	s.queueDeliveryMu.Lock()
	more, notify := s.dispatchDeferredHead()
	s.queueDeliveryMu.Unlock()
	s.notifyWorkStateChanged()
	// Platform callbacks may block or invoke commands. Never run them while
	// holding the delivery lock.
	if notify != nil {
		notify()
	}
	return more
}

func (s *appServerSession) dispatchDeferredHead() (bool, func()) {
	s.queueMu.Lock()
	if len(s.messageQueue) == 0 {
		s.queueMu.Unlock()
		return false, nil
	}
	head := s.messageQueue[0]
	s.queueMu.Unlock()
	s.stateMu.Lock()
	turn, seq, ended, blocked := s.currentTurn, s.turnSequence, s.turnCompletions, s.turnUnsteerable
	completed := s.lastTurnCompletedAt
	s.stateMu.Unlock()
	// A response arriving after its completion will signal us again.
	// Do not spin an expired watchdog or restage files until then.
	if turn == "" && s.startPending() {
		return false, nil
	}
	goal := s.GetGoal()
	attachment := len(head.Images)+len(head.Files) > 0
	idleSince := deferredIdleSince(head, completed)
	watchdog := goal.Active() && turn == "" && time.Since(idleSince) >= deferredIdleWatchdogTimeout
	fallback := watchdog || (!goal.Active() && turn == "") || (attachment && turn == "" && ended > head.afterCompletion)
	if !fallback && (turn == "" || blocked || attachment || head.lastAttempt == seq) {
		return false, nil
	}
	s.queueMu.Lock()
	if len(s.messageQueue) == 0 || s.messageQueue[0] != head || head.epoch != s.queueEpoch {
		s.queueMu.Unlock()
		return true, nil
	}
	batch := []*deferredMessage{head}
	var ticket *nativeStart
	if fallback {
		if head.Target != nil {
			var err error
			ticket, err = s.reserveLocked(0, head.Target)
			if err != nil {
				s.queueMu.Unlock()
				return false, nil
			}
		}
		// Never send another requester's attachments or answer to this target.
		n := 1
		for n < len(s.messageQueue) && s.messageQueue[n].Target == head.Target {
			n++
		}
		batch = append([]*deferredMessage(nil), s.messageQueue[:n]...)
		s.messageQueue = s.messageQueue[n:]
	} else {
		s.messageQueue = s.messageQueue[1:]
		head.lastAttempt = seq
		s.queueAttempts++
	}
	s.queueInFlight += len(batch)
	if watchdog {
		s.queueWatchdogTriggers++
		slog.Warn("codex deferred idle watchdog triggered", "trigger_count", s.queueWatchdogTriggers, "wait_seconds", time.Since(idleSince).Seconds(), "messages", len(batch), "msg_id", head.MessageID)
	}
	s.queueMu.Unlock()
	var err error
	status := core.DeferredInserted
	if fallback {
		var prompts, objectives []string
		var images []core.ImageAttachment
		var files []core.FileAttachment
		asGoal := false
		for _, m := range batch {
			prompts = append(prompts, m.Prompt)
			objectives = append(objectives, m.GoalObjective)
			images = append(images, m.Images...)
			files = append(files, m.Files...)
			asGoal = asGoal || m.AsGoal
		}
		// Goal mode only accepts text objectives. Attachments retain ordinary Send
		// semantics even on always instances, without changing an existing goal.
		if asGoal && !watchdog && !goal.Active() && len(images)+len(files) == 0 {
			_, err = s.setGoalInput(strings.Join(objectives, "\n\n"), ticket)
		} else {
			err = s.sendInput(strings.Join(prompts, "\n\n"), head.MessageID, images, files, ticket)
		}
		status = core.DeferredSent
	} else {
		err = s.SendMidTurn(head.Prompt, head.MessageID, nil, nil)
	}
	if ticket != nil {
		// Never hold the delivery gate waiting for an autonomous started.
		if err == nil {
			s.queueDeliveryMu.Unlock()
			select {
			case <-ticket.Ready():
				err = ticket.Outcome()
			case <-s.contextDone():
				select {
				case <-ticket.Ready():
					err = ticket.Outcome()
				default:
					err = s.contextErr()
				}
			}
			s.queueDeliveryMu.Lock()
		}
		ticket.Release()
	}
	s.queueMu.Lock()
	s.queueInFlight -= len(batch)
	// Only local failures before registration still need a disposition.
	// A response that won its ID survives a later EOF or explicit shutdown.
	var settled settledRPCError
	canceled := false
	if errors.As(err, &settled) {
		canceled = settled.canceled
	} else if err != nil {
		if s.transportErr != nil {
			err = s.transportErr
		} else {
			canceled = s.closing || head.epoch != s.queueEpoch || !s.alive.Load() || (s.ctx != nil && s.ctx.Err() != nil)
		}
	}
	// Retry a refused steer on a later turn, or a fallback that lost the
	// local start reservation. Unknown delivery must never be replayed.
	var uncertain uncertainDelivery
	retry := !canceled && head.epoch == s.queueEpoch && s.alive.Load() && (s.ctx == nil || s.ctx.Err() == nil) && err != nil && !errors.As(err, &uncertain) && (!fallback || errors.Is(err, errTurnBusy))
	if retry {
		s.messageQueue = append(batch, s.messageQueue...)
		s.queueMisses++
	}
	s.queueMu.Unlock()
	if retry {
		slog.Info("codex queued steer deferred to next turn", "msg_id", head.MessageID, "turn_id", turn, "error", err)
		return false, nil
	}
	return true, func() {
		for _, m := range batch {
			if canceled {
				if m.Notify != nil {
					m.Notify(core.DeferredCanceled, nil)
				}
				continue
			}
			slog.Info("codex deferred message delivered", "msg_id", m.MessageID, "disposition", status, "error", err)
			if m.Notify != nil {
				m.Notify(status, err)
			}
		}
	}
}

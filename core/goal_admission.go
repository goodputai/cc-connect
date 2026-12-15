package core

import (
	"fmt"
	"sync/atomic"
)

// The same fence follows a cold placeholder through backend startup.
// Sequence alone cannot distinguish a replacement using the same key.
type goalFence struct {
	canceled atomic.Bool
	pending  atomic.Int32
}
type goalStamp struct {
	fence   *goalFence
	seq     uint64
	key     string
	session *Session
	manager *SessionManager
}

func (s *interactiveState) stampGoalLocked(key string, session *Session, sm *SessionManager) *goalStamp {
	if s.goalFence == nil {
		s.goalFence = &goalFence{}
	}
	return &goalStamp{s.goalFence, s.goalSeq, key, session, sm}
}
func (e *Engine) admitGoal(key string, msg *Message, session *Session, sm *SessionManager) {
	e.interactiveMu.Lock()
	defer e.interactiveMu.Unlock()
	if s := e.interactiveStates[key]; s != nil {
		s.mu.Lock()
		msg.goalStamp = s.stampGoalLocked(key, session, sm)
		msg.goalStamp.fence.pending.Add(1)
		s.mu.Unlock()
	}
}
func (e *Engine) validGoal(s *interactiveState, as AgentSession, m *Message) bool {
	if !e.topicGoalCurrent(m) {
		return false
	}
	g := m.goalStamp
	if g != nil {
		e.interactiveMu.Lock()
		defer e.interactiveMu.Unlock()
		if e.interactiveStates[g.key] != s || g.fence.canceled.Load() || g.manager != nil && g.manager.LookupActive(m.SessionKey) != g.session {
			return false
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.stopped && s.agentSession == as && (g == nil || (g.seq == s.goalSeq && g.fence == s.goalFence))
}
func (q *queuedMessage) asMessage() *Message {
	return &Message{queuedOrigin: q, goalStamp: q.goalStamp, Platform: q.msgPlatform, SessionKey: q.msgSessionKey, ChannelKey: q.channelKey, UserID: q.userID, UserName: q.userName,
		Content: q.content, goalObjective: q.goalObjective, goalAuto: q.goalAuto, topicGoalSet: q.topicGoalSet, topicGoalGeneration: q.topicGoalGeneration, MessageID: q.messageID, Images: q.images, Files: q.files, FromVoice: q.fromVoice, UserMessageTimeMs: q.userMessageTimeMs, ReplyCtx: q.replyCtx}
}

// Serialize the full clear with both the first SetGoal and the transition
// from the engine backlog to the native FIFO, including an empty goal cache.
func (e *Engine) clearAcceptedGoals(p Platform, msg *Message, key string) bool {
	for {
		e.interactiveMu.Lock()
		s := e.interactiveStates[key]
		e.interactiveMu.Unlock()
		if s == nil {
			return false
		}
		s.goalControlMu.Lock()
		s.deferredMu.Lock()
		e.interactiveMu.Lock()
		if e.interactiveStates[key] != s {
			e.interactiveMu.Unlock()
			s.deferredMu.Unlock()
			s.goalControlMu.Unlock()
			continue
		}
		s.mu.Lock()
		s.goalSeq++
		admitted := s.goalFence != nil && s.goalFence.pending.Load() > 0
		if s.goalFence != nil {
			s.goalFence.canceled.Store(true)
			s.goalFence = nil
		}
		as := s.agentSession
		queue, hasQueue := as.(DeferredMessageSender)
		count := 0
		kept := s.pendingMessages[:0]
		for _, item := range s.pendingMessages {
			if item.goalObjective || hasQueue {
				count++
				continue
			}
			kept = append(kept, item)
		}
		s.pendingMessages = kept
		s.mu.Unlock()
		e.interactiveMu.Unlock()
		var callbacks func()
		if clearer, ok := as.(interface{ CancelQueuedGoals() (int, func()) }); ok {
			n, f := clearer.CancelQueuedGoals()
			count += n
			callbacks = f
		} else if hasQueue {
			count += queue.ClearMidTurnMessages()
		}
		s.deferredMu.Unlock()
		controller, ok := as.(GoalController)
		active := ok && as.Alive() && controller.GetGoal().Objective != ""
		var err error
		if active {
			if gc, ok := controller.(interface{ ClearGoalAfterQueue() error }); ok {
				err = gc.ClearGoalAfterQueue()
			} else {
				err = controller.ClearGoal()
			}
		}
		s.goalControlMu.Unlock()
		if callbacks != nil {
			callbacks()
		}
		if hasQueue && count > 0 {
			e.reply(p, msg.ReplyCtx, e.i18n.Tf(MsgDeferredQueueCleared, count))
			if !active {
				return true
			}
		}
		if active {
			if err != nil {
				e.reply(p, msg.ReplyCtx, fmt.Sprintf("清除 goal 失败：%v", err))
			} else {
				e.reply(p, msg.ReplyCtx, "goal 已清除。")
			}
			return true
		}
		if count > 0 || admitted {
			e.reply(p, msg.ReplyCtx, "排队的 goal 已取消。")
			return true
		}
		if ok && as.Alive() {
			if notice, ok := as.(GoalResumeNotice); ok && notice.GoalResumeNotice() != "" {
				old := notice.GoalResumeNotice()
				if e.replyWithError(p, msg.ReplyCtx, fmt.Sprintf("当前没有 goal（上次的已在重启时清除：%s）。", old)) == nil {
					notice.AckGoalResumeNotice(old)
				}
			} else {
				e.reply(p, msg.ReplyCtx, "当前没有 goal。")
			}
			return true
		}
		return false
	}
}

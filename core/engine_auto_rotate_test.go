package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"
)

const dietKey = "test:chat:user"

func dietConfig() AutoRotateConfig {
	return AutoRotateConfig{Enabled: true, MaxTokens: 200000, AfterCompactMaxTokens: 150000, MaxCompacts: 1, HandoffTimeout: 10 * time.Second, HandoffMaxBytes: 4096, Cooldown: 5 * time.Minute, SilentNotice: true, MidTurnWarnTokens: 160000, MidTurnBrakeTokens: 200000}
}

// Only the process and the messaging platform are faked. Inputs and results
// are synchronized separately so tests can interrupt any handoff phase.
type dietAgent struct {
	rotAgent
	calls     chan dietCall
	wrap      func(*dietSession) AgentSession
	failNext  atomic.Bool
	failStart atomic.Bool
}
type dietCall struct {
	s    *dietSession
	text string
}
type dietSession struct {
	*rotAgentSession
	host      *dietAgent
	usage     atomic.Int64
	decisions chan string
}

func (a *dietAgent) CompressCommand() string { return "/compact" }
func (a *dietAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	if a.failStart.Swap(false) {
		return nil, errors.New("candidate failed")
	}
	base, err := a.rotAgent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	s := &dietSession{rotAgentSession: base.(*rotAgentSession), host: a, decisions: make(chan string, 4)}
	if a.wrap != nil {
		return a.wrap(s), nil
	}
	return s, nil
}
func (s *dietSession) Send(text, id string, _ []ImageAttachment, _ []FileAttachment) error {
	fail := s.host.failNext.Swap(false)
	s.host.calls <- dietCall{s, text}
	if fail {
		return errors.New("send failed")
	}
	return nil
}
func (s *dietSession) RespondPermission(_ string, result PermissionResult) error {
	s.decisions <- result.Behavior
	return nil
}
func (s *dietSession) GetContextUsage() *ContextUsage {
	return &ContextUsage{UsedTokens: int(s.usage.Load())}
}
func (s *dietSession) result(text string, tokens int) {
	s.events <- Event{Type: EventResult, Done: true, Content: text, ContextUsage: &ContextUsage{UsedTokens: tokens}}
}
func (s *dietSession) tool(tokens int) {
	s.usage.Store(int64(tokens))
	s.events <- Event{Type: EventToolUse, ToolName: "read"}
}

type dietEnv struct {
	t   *testing.T
	e   *Engine
	a   *dietAgent
	p   *rotPlatform
	key string
}

func newDiet(t *testing.T, wrap func(*dietSession) AgentSession) *dietEnv {
	t.Helper()
	a := &dietAgent{calls: make(chan dietCall, 32), wrap: wrap}
	p := &rotPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}
	e := NewEngine("test", a, []Platform{p}, "", LangEnglish)
	e.streamPreview.Enabled = false
	e.SetAutoRotateConfig(dietConfig())
	t.Cleanup(e.cancel)
	return &dietEnv{t, e, a, p, dietKey}
}
func (d *dietEnv) msg(text string) *Message {
	return &Message{Platform: "test", SessionKey: d.key, Content: text, ReplyCtx: "chat"}
}
func (d *dietEnv) send(text string) { d.e.ReceiveMessage(d.p, d.msg(text)) }
func (d *dietEnv) next(want string) dietCall {
	d.t.Helper()
	select {
	case call := <-d.a.calls:
		if !strings.Contains(call.text, want) {
			d.t.Fatalf("input %q missing %q", call.text, want)
		}
		return call
	case <-time.After(3 * time.Second):
		d.t.Fatalf("waiting for %q, platform=%v", want, d.p.getSent())
	}
	return dietCall{}
}
func (d *dietEnv) active() *Session { return d.e.sessions.LookupActive(d.key) }
func (d *dietEnv) idle() {
	d.t.Helper()
	rotWait(d.t, func() bool { s := d.active(); return s != nil && !s.Busy() })
}
func (d *dietEnv) state() *interactiveState {
	d.e.interactiveMu.Lock()
	defer d.e.interactiveMu.Unlock()
	return d.e.interactiveStates[d.key]
}
func (d *dietEnv) start() *dietSession { d.send("original"); return d.next("original").s }
func (d *dietEnv) summary(s *dietSession, tokens int) {
	d.t.Helper()
	s.result("A_DONE", tokens)
	if d.next("handoff").s != s {
		d.t.Fatal("summary started a separate backend")
	}
}
func (d *dietEnv) rotate() *Session {
	d.t.Helper()
	s := d.start()
	old := d.active()
	d.summary(s, 200000)
	s.result("private-summary", 100)
	d.idle()
	fresh := d.active()
	if fresh == old || fresh.AutoRotatedFrom != old.ID || s.Alive() {
		d.t.Fatal("source still active")
	}
	return fresh
}

func TestAutoRotate_TriggersAtMaxTokensAndPrependsLazyHandoff(t *testing.T) {
	d := newDiet(t, nil)
	fresh := d.rotate()
	if d.a.count() != 1 || len(d.a.calls) != 0 || len(d.p.getSent()) != 1 || fresh.FirstInput().State != "pending" {
		t.Fatal("eager wake or visible summary", d.p.getSent())
	}
	d.send("next")
	c := d.next("private-summary\n\nnext")
	if c.s.id == "backend-0" {
		t.Fatal("reused old process")
	}
	c.s.result("ok", 100)
	d.idle()
	if h := fresh.GetHistory(0); len(h) != 2 || h[0].Content != "next" || fresh.FirstInput().State != "accepted" {
		t.Fatalf("history %v, first %+v", h, fresh.FirstInput())
	}
	d.send("again")
	c = d.next("again")
	if strings.Contains(c.text, "private-summary") {
		t.Fatal("duplicate prefix")
	}
	c.s.result("done", 100)
	d.idle()
}

func TestAutoRotate_AfterCompactThresholdAndMaxCompactsCap(t *testing.T) {
	d := newDiet(t, nil)
	d.e.SetAutoCompressConfig(true, 120000, time.Nanosecond)
	s := d.start()
	old := d.active()
	s.result("done", 120000)
	d.next("/compact")
	s.events <- Event{Type: EventCompact}
	s.result("", 2000)
	d.idle()
	if old.GetCompactCount() != 1 {
		t.Fatal(old.GetCompactCount())
	}
	d.send("below")
	d.next("below").s.result("done", 145000)
	d.idle()
	if len(d.a.calls) != 0 || old.GetCompactCount() != 1 {
		t.Fatal("cap bypassed")
	}
	d.send("above")
	d.summary(d.next("above").s, 160000)
	s.result("summary", 100)
	d.idle()
	if d.active() == old || d.active().GetCompactCount() != 0 || d.active().GetLastContextTokens() != 0 {
		t.Fatal("failed to reset counters")
	}
}

func TestAutoRotate_InQueuedTurnAndDrainPendingMessages(t *testing.T) {
	for _, via := range []string{"first", "queued", "drain"} {
		t.Run(via, func(t *testing.T) {
			d := newDiet(t, nil)
			s := d.start()
			old := d.active()
			if via == "drain" {
				d.e.SetAutoCompressConfig(true, 100000, time.Nanosecond)
			}
			d.send("second")
			d.send("third")
			if via != "first" {
				s.result("done", 110000)
				if via == "drain" {
					d.next("/compact").s.result("compact ok", 100)
				}
				if d.next("second").s != s {
					t.Fatal("premature rotation")
				}
			}
			d.summary(s, 210000)
			s.result("carry", 100)
			c := d.next("carry")
			if c.s == s || d.active() == old {
				t.Fatal("queued input not migrated")
			}
			if via == "first" {
				if !strings.Contains(c.text, "second") {
					t.Fatal("wrong FIFO order")
				}
				c.s.result("answer", 100)
				c = d.next("third")
				if strings.Contains(c.text, "carry") {
					t.Fatal("duplicate prefix")
				}
			}
			if !strings.Contains(c.text, "third") {
				t.Fatal("lost queue tail")
			}
			c.s.result("last", 100)
			d.idle()
			if old.Busy() || len(d.a.calls) != 0 {
				t.Fatal("leaked reservation or turn")
			}
		})
	}
}

type dietSteer struct {
	*dietSession
	steer func(string) error
}

func (s *dietSteer) SendMidTurn(text, id string, _ []ImageAttachment, _ []FileAttachment) error {
	return s.steer(text)
}

type dietRPC struct{ *dietSteer }

func (s *dietRPC) GoalTurnRunning() bool { return true }

type dietCancel struct {
	*dietSession
	cancelled chan struct{}
}

func (s *dietCancel) CancelTurn() error { close(s.cancelled); return nil }

type dietGoal struct{ *dietSession }

func (s *dietGoal) GetGoal() GoalInfo { return GoalInfo{} }
func (s *dietGoal) ClearGoal() error  { return nil }
func (s *dietGoal) SetGoal(text string) (GoalInfo, error) {
	return GoalInfo{Objective: text}, s.Send(text, "", nil, nil)
}

type dietSync struct{ *dietSession }

func (s *dietSync) Send(text, id string, _ []ImageAttachment, _ []FileAttachment) error {
	if !strings.Contains(text, "handoff") {
		return s.dietSession.Send(text, id, nil, nil)
	}
	// More than the entire event buffer. A synchronous caller cannot complete.
	for range cap(s.events) + 1 {
		s.events <- Event{Type: EventText, Content: "part"}
	}
	s.result("synchronous summary", 1)
	return nil
}

func TestAutoRotate_HandoffConcurrencyGuards(t *testing.T) {
	t.Run("arrival", func(t *testing.T) {
		var steers atomic.Int32
		d := newDiet(t, func(s *dietSession) AgentSession {
			return &dietRPC{&dietSteer{s, func(string) error { steers.Add(1); return nil }}}
		})
		s := d.start()
		d.summary(s, 210000)
		d.send("during")
		s.result("carry", 100)
		c := d.next("carry\n\nduring")
		if c.s == s || steers.Load() != 0 {
			t.Fatal("injected into summary")
		}
		c.s.result("done", 1)
		d.idle()
	})
	for _, acp := range []bool{false, true} {
		t.Run(fmt.Sprintf("stop-ACP-%v", acp), func(t *testing.T) {
			cancelled := make(chan struct{})
			d := newDiet(t, func(s *dietSession) AgentSession {
				if acp {
					return &dietCancel{s, cancelled}
				}
				return s
			})
			s := d.start()
			old := d.active()
			d.summary(s, 200000)
			start := time.Now()
			if !d.e.stopInteractiveSession(d.key, nil, nil) {
				t.Fatal("stop missed")
			}
			d.idle()
			if time.Since(start) > time.Second || d.active() != old || len(d.e.sessions.snapshotForDiet()) != 0 {
				t.Fatal("cancel ignored or fell back")
			}
			if acp {
				select {
				case <-cancelled:
				default:
					t.Fatal("CancelTurn not called")
				}
			}
		})
	}
	t.Run("manual wins", func(t *testing.T) {
		d := newDiet(t, nil)
		s := d.start()
		old := d.active()
		d.summary(s, 200000)
		op, err := d.e.ScheduleRotation(RotateRequest{SessionKey: d.key, ExpectedSessionID: old.ID, RequestID: "manual", Handoff: "manual handoff"})
		if err != nil {
			t.Fatal(err)
		}
		c := d.next("manual handoff")
		c.s.result("manually switched", 1)
		d.idle()
		if d.active().ID != op.TargetID || d.active().FirstInput().AutoHandoff || len(d.e.sessions.snapshotForDiet()) != 1 {
			t.Fatal("manual lost priority")
		}
	})
	t.Run("queued goal", func(t *testing.T) {
		d := newDiet(t, func(s *dietSession) AgentSession { return &dietGoal{s} })
		s := d.start()
		d.summary(s, 200000)
		msg := d.msg("objective")
		msg.goalObjective = true
		d.e.ReceiveMessage(d.p, msg)
		s.result("carry", 100)
		c := d.next("objective")
		if c.text != "objective" || d.active().FirstInput().State != "pending" {
			t.Fatal("queued goal consumed a private handoff")
		}
		c.s.result("done", 10)
		d.idle()
		if strings.Contains(strings.Join(d.p.getSent(), ""), "carry") || d.active().GetHistory(0)[0].Content != "objective" {
			t.Fatal("dirty goal history")
		}
	})
	t.Run("synchronous Send", func(t *testing.T) {
		d := newDiet(t, func(s *dietSession) AgentSession { return &dietSync{s} })
		d.start().result("done", 200000)
		d.idle()
		if first := d.active().FirstInput(); first == nil || first.Text != "synchronous summary" {
			t.Fatal(first)
		}
	})
}

func (sm *SessionManager) snapshotForDiet() map[string]*RotationOperation {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.snapshotLocked().Rotations
}

func TestAutoRotate_SecondaryActiveLaneVsSideSession(t *testing.T) {
	for _, route := range []string{"test:oc_x:ou_a331", "test:oc_x:ou_a331:topic"} {
		t.Run(route, func(t *testing.T) {
			d := newDiet(t, nil)
			d.key = route
			d.rotate()
			if d.a.count() != 1 || len(d.p.getSent()) != 1 {
				t.Fatal("unexpected wake or notice")
			}
		})
	}
	for _, kind := range []string{"cron", "timer", "queue"} {
		t.Run(kind, func(t *testing.T) {
			var reminders atomic.Int32
			d := newDiet(t, func(s *dietSession) AgentSession {
				return &dietSteer{s, func(string) error { reminders.Add(1); return nil }}
			})
			sm := d.e.sessions
			main := sm.GetOrCreateActive(d.key)
			side := sm.NewSideSession(d.key, kind)
			if !side.TryLock() {
				t.Fatal("side lock")
			}
			done := make(chan error, 1)
			go func() {
				done <- d.e.processInteractiveMessageWith(d.p, d.msg("isolated"), side, d.a, sm, d.key+"#"+kind+":1", "", d.key)
			}()
			c := d.next("isolated")
			c.s.tool(210000)
			c.s.events <- Event{Type: EventCompact}
			c.s.result("ok", 210000)
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("side session attempted to rotate")
			}
			if d.active() != main || reminders.Load() != 2 || side.GetCompactCount() != 1 || len(sm.snapshotForDiet()) != 0 || len(d.a.calls) != 0 {
				t.Fatal("unexpected side effects")
			}
		})
	}
	t.Run("muted reuse", func(t *testing.T) {
		d := newDiet(t, nil)
		cfg := dietConfig()
		cfg.SilentNotice = false
		d.e.SetAutoRotateConfig(cfg)
		old := d.e.sessions.GetOrCreateActive(d.key)
		old.TryLock()
		msg := d.msg("reuse")
		msg.UserID = "timer"
		go d.e.processInteractiveMessageWith(&mutePlatform{d.p}, msg, old, d.a, d.e.sessions, d.key, "", d.key)
		s := d.next("reuse").s
		d.summary(s, 200000)
		s.result("carry", 1)
		d.idle()
		if d.active() == old || len(d.p.getSent()) != 0 {
			t.Fatal("muted delivery leaked or reuse missed rotation", d.p.getSent())
		}
	})
}

type dietNotice struct {
	*rotPlatform
	entered, release chan struct{}
}

func (p *dietNotice) Send(ctx context.Context, rc any, text string) error {
	if strings.Contains(text, "Switched to session") {
		close(p.entered)
		<-p.release
	}
	return p.rotPlatform.Send(ctx, rc, text)
}
func TestAutoRotate_EmptyQueueIdleStopAndConcurrentArrival(t *testing.T) {
	t.Run("idle stop", func(t *testing.T) {
		d := newDiet(t, nil)
		d.rotate()
		if d.state() == nil || d.e.stopInteractiveSession(d.key, nil, nil) || d.state() != nil {
			t.Fatal("idle placeholder treated as live")
		}
		d.send("next")
		d.next("private-summary\n\nnext").s.result("ok", 1)
		d.idle()
	})
	t.Run("arrival during publication", func(t *testing.T) {
		d := newDiet(t, nil)
		p := &dietNotice{d.p, make(chan struct{}), make(chan struct{})}
		cfg := dietConfig()
		cfg.SilentNotice = false
		d.e.SetAutoRotateConfig(cfg)
		d.e.ReceiveMessage(p, d.msg("first"))
		s := d.next("first").s
		d.summary(s, 200000)
		s.result("carry", 1)
		select {
		case <-p.entered:
		case <-time.After(time.Second):
			t.Fatal("missing switch notice")
		}
		d.send("queued")
		close(p.release)
		c := d.next("carry\n\nqueued")
		if c.s == s {
			t.Fatal("old process received queued turn")
		}
		c.s.result("ok", 1)
		d.idle()
		if strings.Contains(strings.Join(p.getSent(), ""), d.e.i18n.T(MsgPreviousProcessing)) {
			t.Fatal("spurious busy response")
		}
	})
}

func TestAutoRotate_HandoffTimeoutAndToolViolationFallback(t *testing.T) {
	for _, event := range []Event{{}, {Type: EventToolUse}, {Type: EventPermissionRequest, RequestID: "r"}, {Type: EventError, Error: errors.New("failed")}, {Type: EventResult, Done: true}} {
		t.Run("fallback-"+string(event.Type), func(t *testing.T) {
			d := newDiet(t, nil)
			cfg := dietConfig()
			cfg.HandoffTimeout = 200 * time.Millisecond
			d.e.SetAutoRotateConfig(cfg)
			s := d.start()
			d.summary(s, 200000)
			if event.Type != "" {
				s.events <- event
			}
			d.idle()
			if event.Type == EventPermissionRequest && (len(s.decisions) != 1 || <-s.decisions != "deny") {
				t.Fatal("permission not denied")
			}
			first := d.active().FirstInput()
			if first == nil || !strings.Contains(first.Text, "original") || !strings.Contains(first.Text, "A_DONE") {
				t.Fatal("missing history fallback", first)
			}
		})
	}
	t.Run("streamed summary", func(t *testing.T) {
		d := newDiet(t, nil)
		s := d.start()
		d.summary(s, 200000)
		s.events <- Event{Type: EventText, Content: "streamed "}
		s.events <- Event{Type: EventText, Content: "carry"}
		s.result("", 1)
		d.idle()
		if first := d.active().FirstInput(); first == nil || first.Text != "streamed carry" {
			t.Fatal(first)
		}
	})
	t.Run("utf8", func(t *testing.T) {
		d := newDiet(t, nil)
		s := d.start()
		d.summary(s, 200000)
		s.result(strings.Repeat("汉", 2000), 1)
		d.idle()
		text := d.active().FirstInput().Text
		if len(text) != 4095 || !utf8.ValidString(text) {
			t.Fatal("invalid byte truncation")
		}
	})
}

func TestAutoRotate_CloseFailureRetainsOldWithCooldownAndDrainsQueue(t *testing.T) {
	oldClose, oldForce := rotationCloseWait, rotationForceWait
	rotationCloseWait, rotationForceWait = 20*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { rotationCloseWait, rotationForceWait = oldClose, oldForce })
	d := newDiet(t, nil)
	s := d.start()
	old := d.active()
	closeGate := make(chan struct{})
	defer close(closeGate)
	s.mu.Lock()
	s.closeBlock = closeGate
	s.forceIneffective = true
	s.mu.Unlock()
	d.summary(s, 210000)
	d.send("queued")
	s.result("summary", 10)
	c := d.next("queued")
	if c.s == s || s.forceCount() != 1 || d.active() != old {
		t.Fatal("failed close did not resume old session")
	}
	c.s.result("high again", 210000)
	d.idle()
	ops := d.e.sessions.snapshotForDiet()
	if len(ops) != 1 || len(d.a.calls) != 0 || d.active() != old {
		t.Fatal("lost cooldown", ops)
	}
	for _, op := range ops {
		if op.Status != "FAILED" {
			t.Fatal(op)
		}
	}
	d.a.mu.Lock()
	defer d.a.mu.Unlock()
	if len(d.a.resumeIDs) != 2 || d.a.resumeIDs[1] != s.id {
		t.Fatal(d.a.resumeIDs)
	}
}

func TestAutoRotate_CodexPreWrittenAgentIDAndCrashRecovery(t *testing.T) {
	for _, mode := range []string{"send-error", "crash", "assistant", "manual", "manual-send-error"} {
		t.Run(mode, func(t *testing.T) {
			d := newDiet(t, nil)
			path := filepath.Join(t.TempDir(), "sessions.json")
			sm := NewSessionManager(path)
			old := sm.GetOrCreateActive(d.key)
			old.SetLastContextTokens(205000)
			old.IncrementCompactCount()
			var op RotationOperation
			var err error
			manual := strings.HasPrefix(mode, "manual")
			if manual {
				op, err = sm.PrepareRotation(d.key, old.ID, "req", "", "carry")
				if _, e := sm.PrepareAutoRotation(d.key, old.ID, "other", "summary"); !errors.Is(e, ErrRotationStale) {
					t.Fatal("automatic registration superseded manual")
				}
			} else {
				op, err = sm.PrepareAutoRotation(d.key, old.ID, "req", "carry")
			}
			if err != nil {
				t.Fatal(err)
			}
			fresh, err := sm.CommitRotation(op)
			if err != nil {
				t.Fatal(err)
			}
			fresh.SetAgentSessionID("prewritten", d.a.Name())
			if mode == "assistant" {
				fresh.AddHistory("assistant", "already done")
			}
			failed := strings.HasSuffix(mode, "send-error")
			if !failed {
				if err := sm.SetFirstInputState(fresh, "in_flight"); err != nil {
					t.Fatal(err)
				}
			}
			sm.Save()
			d.e.sessions = NewSessionManager(path)
			sm = d.e.sessions
			fresh = d.active()
			if sm.FindByID(old.ID).GetCompactCount() != 1 || sm.FindByID(old.ID).GetLastContextTokens() != 205000 || fresh.FirstInput().AutoHandoff == manual {
				t.Fatal("lost metadata")
			}
			if !manual && fresh.AutoRotatedFrom != old.ID {
				t.Fatal("lost source ID")
			}
			if failed {
				d.a.failNext.Store(true)
				d.send("failed")
				d.next("carry")
				d.idle()
				want := "pending"
				if manual {
					want = "uncertain"
				}
				if first := fresh.FirstInput(); first.State != want {
					t.Fatalf("failed Send receipt %+v", first)
				}
			}
			d.send("retry")
			if manual {
				rotWait(t, func() bool {
					return strings.Contains(strings.Join(d.p.getSent(), ""), d.e.i18n.T(MsgRotationUncertain))
				})
				if len(d.a.calls) != 0 {
					t.Fatal("uncertain handoff sent again")
				}
				return
			}
			c := d.next("retry")
			if strings.Contains(c.text, "carry") == (mode == "assistant") {
				t.Fatalf("wrong resume input %q", c.text)
			}
			c.s.result("done", 100)
			d.idle()
			if fresh.FirstInput().State != "accepted" {
				t.Fatal(fresh.FirstInput())
			}
			for _, h := range fresh.GetHistory(0) {
				if strings.Contains(h.Content, "carry") {
					t.Fatal("dirty history", h)
				}
			}
		})
	}
}

func TestQueueOrphanMidTurnReminder(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"accepted", nil},
		{"rejected", errors.New("turn ended")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				at := time.Now().UTC()
				original := &queueTurnObservation{lastEventAt: at}
				next := &queueTurnObservation{lastEventAt: at}
				started, release := make(chan struct{}), make(chan struct{})
				backend := &dietRPC{&dietSteer{steer: func(string) error {
					close(started)
					<-release
					return tc.err
				}}}
				state := &interactiveState{agentSession: backend, queueTurn: original}
				e := &Engine{}
				e.dispatchMidTurnSoftBrake(t.Context(), state, backend, backend, "context warning")
				<-started
				if !state.mu.TryLock() {
					close(release)
					t.Fatal("reminder RPC held the reader lock")
				}
				state.queueTurn = next
				state.mu.Unlock()
				if !original.lastEventAt.Equal(at) {
					t.Error("pending reminder already counted as activity")
				}
				close(release)
				synctest.Wait()
				if original.lastEventAt.After(at) != (tc.err == nil) || !next.lastEventAt.Equal(at) {
					t.Fatalf("reminder activity: original=%v next=%v, initial=%v", original.lastEventAt, next.lastEventAt, at)
				}
			})
		})
	}
}

func TestMidTurn_FleetMetricsAndCapabilityRoutedSoftBrake(t *testing.T) {
	t.Run("serialized stdin", func(t *testing.T) {
		var state *interactiveState
		var count atomic.Int32
		var unlocked atomic.Bool
		d := newDiet(t, func(s *dietSession) AgentSession {
			return &dietSteer{s, func(string) error {
				if state.mu.TryLock() {
					state.mu.Unlock()
					unlocked.Store(true)
				}
				count.Add(1)
				return nil
			}}
		})
		s := d.start()
		state = d.state()
		s.events <- Event{Type: EventCompact}
		api := &APIServer{engines: map[string]*Engine{"test": d.e}}
		for i, n := range []int{170000, 185000, 210000, 220000} {
			s.tool(n)
			rotWait(t, func() bool { return d.active().GetLastContextTokens() == n && count.Load() == int32(1+i/2) })
			res := httptest.NewRecorder()
			serveQueueFleet(res, httptest.NewRequest("GET", "/v1/fleet", nil), []queueFleetNode{{Instance: "test", Sessions: api.queueSessions("test")}})
			var nodes []queueFleetNode
			if err := json.Unmarshal(res.Body.Bytes(), &nodes); err != nil || len(nodes) != 1 || len(nodes[0].Sessions) != 1 {
				t.Fatal(err, res.Body.String())
			}
			row := nodes[0].Sessions[0]
			if row.ContextTokens != n || row.CompactCount != 1 || !strings.Contains(res.Body.String(), "context_tokens") || !strings.Contains(res.Body.String(), "compact_count") {
				t.Fatal(res.Body.String())
			}
		}
		// Queue without steering the already busy turn.
		d.e.queueMessageForBusySessionResult(d.p, d.msg("second"), d.key, d.active())
		s.result("first done", 100)
		d.next("second").s.tool(220000)
		rotWait(t, func() bool { return count.Load() == 4 })
		s.result("done", 100)
		d.idle()
		if count.Load() != 4 || unlocked.Load() {
			t.Fatal("late or unlocked stdin reminder")
		}
	})
	t.Run("blocking RPC", func(t *testing.T) {
		started := make(chan struct{}, 2)
		finished := make(chan struct{}, 2)
		d := newDiet(t, func(s *dietSession) AgentSession {
			return &dietRPC{&dietSteer{s, func(string) error {
				started <- struct{}{}
				time.Sleep(5 * time.Second)
				finished <- struct{}{}
				return nil
			}}}
		})
		s := d.start()
		state := d.state()
		state.mu.Lock()
		state.approveAll = true
		state.mu.Unlock()
		s.tool(210000)
		for range 2 {
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("RPC serialized with reader")
			}
		}
		s.events <- Event{Type: EventPermissionRequest, RequestID: "r", ToolName: "read"}
		select {
		case action := <-s.decisions:
			if action != "allow" {
				t.Fatal(action)
			}
		case <-time.After(time.Second):
			t.Fatal("blocked permission")
		}
		s.result("done", 1)
		d.idle()
		if len(finished) > 0 {
			t.Fatal("terminal event waited for RPC")
		}
		for range 2 {
			select {
			case <-finished:
			case <-time.After(6 * time.Second):
				t.Fatal("RPC did not return")
			}
		}
	})
}

func TestEventCompact_ThreeBackendsAndRunCompressAccuracy(t *testing.T) {
	// Adapter tests supply the other half of this contract: one EventCompact
	// per completed compaction, followed by the original result semantics.
	for _, auto := range []bool{true, false} {
		for _, success := range []bool{true, false} {
			t.Run(fmt.Sprintf("auto-%v-success-%v", auto, success), func(t *testing.T) {
				d := newDiet(t, nil)
				session := d.e.sessions.GetOrCreateActive(d.key)
				as, _ := d.a.StartSession(d.e.ctx, "")
				s := as.(*dietSession)
				state := &interactiveState{agentSession: as, platform: d.p}
				done := make(chan bool, 1)
				go func() { done <- d.e.runCompress(state, s, "/compact", session, d.e.sessions, d.key, d.p, "chat", auto) }()
				d.next("/compact")
				s.events <- Event{Type: EventCompact}
				s.events <- Event{Type: EventResult, Done: false}
				want := 0
				if success {
					want = 1
					s.result("", 0)
				} else {
					s.events <- Event{Type: EventError, Error: errors.New("no compact")}
				}
				select {
				case alive := <-done:
					if !alive || session.GetCompactCount() != want {
						t.Fatalf("alive=%v count=%d want=%d", alive, session.GetCompactCount(), want)
					}
				case <-time.After(time.Second):
					t.Fatal("command did not finish")
				}
			})
		}
	}
}

func TestAutoRotate_ConfigHotReloadRace(t *testing.T) {
	d := newDiet(t, nil)
	s := d.start()
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 2000 {
			cfg := dietConfig()
			cfg.Enabled = i%2 == 0
			cfg.MaxTokens += i
			d.e.SetAutoRotateConfig(cfg)
			d.e.SetAutoCompressConfig(false, 0, 0)
		}
	})
	wg.Go(func() {
		for range 2000 {
			cfg := d.e.getAutoRotateConfig()
			if cfg.MaxTokens < 200000 || cfg.HandoffMaxBytes != 4096 {
				t.Error("torn snapshot")
				return
			}
		}
	})
	for range 20 {
		s.tool(120000)
	}
	s.result("done", 100)
	d.idle()
	wg.Wait()
	if d.active().AutoRotatedFrom != "" {
		t.Fatal("unexpected switch")
	}
}

func TestAutoRotate_DeliveryAndLifecycleGuards(t *testing.T) {
	for _, mode := range []string{"disabled", "failed delivery", "generation", "shutdown", "push", "native goal"} {
		t.Run(mode, func(t *testing.T) {
			var wrap func(*dietSession) AgentSession
			if mode == "native goal" {
				wrap = func(s *dietSession) AgentSession { return &dietActiveGoal{&dietGoal{s}} }
			}
			d := newDiet(t, wrap)
			if mode == "disabled" {
				d.e.SetAutoRotateConfig(AutoRotateConfig{})
			}
			d.p.sendErr = mode == "failed delivery"
			s := d.start()
			old := d.active()
			switch mode {
			case "generation":
				d.summary(s, 200000)
				d.e.cancelScheduledRotation(d.key, "lifecycle changed")
			case "shutdown":
				d.summary(s, 200000)
				d.e.cancel()
			case "push":
				d.summary(s, 200000)
				st := d.state()
				st.mu.Lock()
				st.pushDrain = true
				st.mu.Unlock()
				s.result("ignored", 10)
			default:
				s.result("A_DONE", 210000)
			}
			d.idle()
			if d.active() != old || len(d.e.sessions.snapshotForDiet()) != 0 || len(d.a.calls) != 0 {
				t.Fatal("unsafe rotation")
			}
		})
	}
}

type dietActiveGoal struct{ *dietGoal }

func (*dietActiveGoal) GetGoal() GoalInfo { return GoalInfo{Status: "active"} }

func TestAutoRotate_CommitFailureAndLateCancellation(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel-%v", cancel), func(t *testing.T) {
			d := newDiet(t, nil)
			s := d.start()
			old := d.active()
			gate := make(chan struct{})
			s.mu.Lock()
			s.closeBlock = gate
			s.mu.Unlock()
			d.summary(s, 200000)
			s.result("carry", 1)
			rotWait(t, func() bool { _, ok := d.e.sessions.PendingRotation(d.key, old.ID); return ok })
			d.send("late arrival")
			if cancel {
				d.e.cancelScheduledRotation(d.key, "changed during Close")
			} else {
				bad := t.TempDir()
				d.e.sessions.mu.Lock()
				d.e.sessions.storePath = bad
				d.e.sessions.mu.Unlock()
			}
			close(gate)
			c := d.next("late arrival")
			if d.active() != old || c.s == s || strings.Contains(c.text, "carry") {
				t.Fatal("late cancellation or commit failure lost source")
			}
			c.s.result("done", 1)
			d.idle()
			want := "FAILED"
			if cancel {
				want = "CANCELLED"
			}
			if ops := d.e.sessions.snapshotForDiet(); len(ops) != 1 {
				t.Fatal("missing receipt")
			} else {
				for _, op := range ops {
					if op.Status != want {
						t.Fatal(op.Status)
					}
				}
			}
		})
	}
}

// A non-blocking drain cannot protect against private output that arrives
// after the next foreground Send has already started.
func TestAutoRotate_AbortedPrivateTurnDetachesSource(t *testing.T) {
	for _, mode := range []string{"lifecycle", "timeout-prepare-failure", "manual-start-failure"} {
		t.Run(mode, func(t *testing.T) {
			d := newDiet(t, nil)
			cfg := dietConfig()
			if mode == "timeout-prepare-failure" {
				cfg.HandoffTimeout = 150 * time.Millisecond
			}
			d.e.SetAutoRotateConfig(cfg)
			s := d.start()
			old, state := d.active(), d.state()
			d.summary(s, 200000)
			switch mode {
			case "lifecycle":
				done := d.e.beginRotationLifecycle(d.key)
				done()
			case "timeout-prepare-failure":
				// A directory cannot be replaced with the session meta file.
				bad := t.TempDir()
				d.e.sessions.mu.Lock()
				d.e.sessions.storePath = bad
				d.e.sessions.mu.Unlock()
			case "manual-start-failure":
				d.a.failStart.Store(true)
				if _, err := d.e.ScheduleRotation(RotateRequest{SessionKey: d.key, ExpectedSessionID: old.ID, RequestID: "manual", Handoff: "operator"}); err != nil {
					t.Fatal(err)
				}
			}
			// A failed manual preparation enqueues its own recovery notice.
			if mode == "manual-start-failure" {
				wake := d.next("session switch failed")
				if wake.s == s {
					t.Fatal("manual failure wake reused the private turn")
				}
				wake.s.result("wake delivered", 1)
			}
			d.idle()
			d.e.sessions.mu.Lock()
			d.e.sessions.storePath = ""
			d.e.sessions.mu.Unlock()
			state.mu.Lock()
			detached := state.agentSession == nil && state.rotationRecovery && state.eventsNeedResync
			failed := !state.lastAutoRotateAttemptAt.IsZero()
			state.mu.Unlock()
			if d.active() != old || s.Alive() || (!detached && mode != "manual-start-failure") || (mode == "timeout-prepare-failure" && !failed) {
				t.Fatalf("source alive=%t detached=%t failed=%t", s.Alive(), detached, failed)
			}
			d.send("follow up")
			c := d.next("follow up")
			s.result("LATE_PRIVATE_OUTPUT", 1)
			c.s.result("public answer", 1)
			d.idle()
			d.a.mu.Lock()
			resumed := len(d.a.resumeIDs) == 2 && d.a.resumeIDs[1] == s.id
			d.a.mu.Unlock()
			out := strings.Join(d.p.getSent(), "\n")
			if c.s == s || !resumed || strings.Contains(out, "LATE_PRIVATE_OUTPUT") || !strings.Contains(out, "public answer") {
				t.Fatalf("resumed=%t replies=%q", resumed, out)
			}
		})
	}
}

type dietClosing struct {
	*dietSession
	entered chan struct{}
}

func (s *dietClosing) Close() error {
	close(s.entered)
	return s.dietSession.Close()
}

func TestAutoRotate_ManualBeforeRecoveryQueue(t *testing.T) {
	for _, phase := range []string{"summary", "close"} {
		t.Run(phase, func(t *testing.T) {
			entered := make(chan struct{})
			d := newDiet(t, func(s *dietSession) AgentSession {
				if s.host.count() == 1 {
					return &dietClosing{s, entered}
				}
				return s
			})
			s := d.start()
			old := d.active()
			d.summary(s, 200000)
			d.send("queued input")
			gate := make(chan struct{})
			if phase == "close" {
				s.mu.Lock()
				s.closeBlock = gate
				s.mu.Unlock()
				s.result("private summary", 1)
				select {
				case <-entered:
				case <-time.After(time.Second):
					close(gate)
					t.Fatal("auto rotation never reached Close")
				}
			}
			op, err := d.e.ScheduleRotation(RotateRequest{SessionKey: d.key, ExpectedSessionID: old.ID, RequestID: "manual", Handoff: "operator handoff"})
			close(gate)
			if err != nil {
				t.Fatal(err)
			}
			c := d.next("operator handoff")
			if c.s == s || d.active().ID != op.TargetID {
				t.Fatal("manual switch did not acquire the route")
			}
			c.s.result("switched", 1)
			next := d.next("queued input")
			if next.s != c.s || strings.Contains(next.text, "private summary") {
				t.Fatal("queue ran on wrong process or received stale summary")
			}
			next.s.result("done", 1)
			d.idle()
			d.a.mu.Lock()
			defer d.a.mu.Unlock()
			if len(d.a.resumeIDs) != 2 || d.a.resumeIDs[1] != "" {
				t.Fatalf("unexpected old-session resume: %v", d.a.resumeIDs)
			}
		})
	}
}

func TestAutoRotate_GoalDefersPrivatePrefix(t *testing.T) {
	for _, via := range []string{"direct", "queued", "drain", "queued-retry"} {
		t.Run(via, func(t *testing.T) {
			d := newDiet(t, func(s *dietSession) AgentSession { return &dietGoal{s} })
			fresh := d.rotate()
			msg := d.msg("objective")
			msg.goalObjective = true
			d.e.ReceiveMessage(d.p, msg)
			c := d.next("objective")
			if c.text != "objective" || fresh.FirstInput().State != "pending" {
				t.Fatalf("SetGoal received %q, receipt=%s", c.text, fresh.FirstInput().State)
			}
			if via != "direct" {
				d.send("ordinary")
			}
			if via == "queued-retry" {
				d.a.failNext.Store(true)
			}
			if via == "drain" {
				d.e.SetAutoCompressConfig(true, 100000, time.Minute)
				c.s.result("goal done", 120000)
				d.next("/compact").s.result("compacted", 1)
			} else {
				c.s.result("goal done", 1)
			}
			if via == "queued-retry" {
				d.next("private-summary\n\nordinary")
			}
			if via == "direct" || via == "queued-retry" {
				d.idle()
				if fresh.FirstInput().State != "pending" {
					t.Fatal("automatic prefix was lost before delivery")
				}
				d.send("ordinary")
			}
			d.next("private-summary\n\nordinary").s.result("ok", 1)
			d.idle()
			if fresh.FirstInput().State != "accepted" || strings.Contains(strings.Join(d.p.getSent(), ""), "private-summary") {
				t.Fatal("prefix receipt missing or private goal leaked")
			}
		})
	}
}

// A graceful cancellation can fail after the private reader has already
// closed its transport. Falling back to another Close would double-close ACP.
type dietLateCancel struct {
	*dietSession
	closed chan struct{}
	closes atomic.Int32
}

func (s *dietLateCancel) Close() error {
	if s.closes.Add(1) == 1 {
		defer close(s.closed)
	}
	return s.dietSession.Close()
}

func (s *dietLateCancel) CancelTurn() error {
	select {
	case <-s.closed:
	case <-time.After(time.Second):
		return errors.New("private turn was not interrupted")
	}
	return errors.New("transport already closed")
}

func TestAutoRotate_LateCancelFailureDoesNotCloseTwice(t *testing.T) {
	var source *dietLateCancel
	d := newDiet(t, func(s *dietSession) AgentSession {
		source = &dietLateCancel{dietSession: s, closed: make(chan struct{})}
		return source
	})
	s := d.start()
	d.summary(s, 200000)
	done := make(chan struct{})
	if !d.e.stopInteractiveSessionMatching(d.key, true, nil, func() { close(done) }) {
		t.Fatal("stop missed the handoff")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("stop did not finish")
	}
	d.idle()
	if source.closes.Load() != 1 || d.state() == nil {
		t.Fatalf("source closes=%d, recovery placeholder lost=%v", source.closes.Load(), d.state() == nil)
	}
}

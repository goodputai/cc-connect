package core

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Let the old turn finish its busy check, win the empty queue and then
// lose ownership in the acceptance callback, before it can start a backend.
func TestDrainOrphanedQueueRetryGeneration(t *testing.T) {
	e, p, a := qxEnv(t)
	first := e.sessions.GetOrCreateActive(qxRoute)
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	g := &qxRecallGate{p, make(chan struct{}), make(chan struct{})}
	old := qxPrimary(e)
	old.mu.Lock()
	old.platform, old.currentMessageID = g, "previous"
	old.mu.Unlock()
	accepted, resume := make(chan struct{}), make(chan struct{})
	go e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: qxRoute, MessageID: "old", Content: "OLD", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { close(accepted); <-resume }})
	qxSignal(t, g.entered)
	qxEndPatrol(t, x, side, first, a)
	close(g.release)
	qxSignal(t, accepted)
	tfSend(e, p.tfPlatform, "", "/new")
	second := e.sessions.LookupActive(qxRoute)
	if second == first {
		t.Fatal("/new did not switch sessions")
	}
	tfSend(e, p.tfPlatform, "", "WARM")
	hot := tfNext(t, a, "WARM")
	hot.s.finish("READY")
	qxUntil(t, func() bool { return !second.Busy() })
	before := qxPrimary(e)
	close(resume)
	qxUntil(t, func() bool { return !first.Busy() || len(a.started) > 0 })
	if len(a.started) > 0 {
		stale := <-a.started
		stale.s.finish("STALE")
		qxUntil(t, func() bool { return !first.Busy() })
		t.Fatalf("stale turn sent %q after /new", stale.prompt)
	}
	if !hot.s.Alive() || qxPrimary(e) != before || len(first.GetHistory(0)) != 0 {
		t.Fatal("old retry touched replacement backend or history")
	}
}

func qxSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(4 * time.Second):
		t.Fatal("gate not reached")
	}
}

type qxPromptGate struct {
	*tqPlatform
	entered, release chan struct{}
	err              error
}

func (p *qxPromptGate) Send(ctx context.Context, reply any, body string) error {
	if body == "VISIBLE" {
		close(p.entered)
		select {
		case <-p.release:
			return p.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return p.tqPlatform.Send(ctx, reply, body)
}

func TestQueueExecutorAcceptOrdinaryStartup(t *testing.T) {
	for _, kind := range []string{"ok", "copy_failed", "hot_removed"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			gate := &qxPromptGate{tqPlatform: p, entered: make(chan struct{}), release: make(chan struct{})}
			e.platforms = []Platform{gate}
			s := e.sessions.GetOrCreateActive(qxRoute)
			switch kind {
			case "copy_failed":
				gate.err = errors.New("code=230002")
			case "hot_removed":
				tfSend(e, gate.tfPlatform, "", "HOT")
				tfNext(t, a, "HOT").s.finish("READY")
				qxUntil(t, func() bool { return !s.Busy() })
				st := qxPrimary(e)
				st.mu.Lock()
				st.platform = gate
				st.mu.Unlock()
			}
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
			_, code, err := x.accept(queueTurnRequest{ItemID: "regular", Project: "test", SessionKey: qxRoute, Prompt: "VISIBLE", Visible: true})
			if err != nil || code != http.StatusAccepted {
				t.Fatalf("accept %d %v", code, err)
			}
			qxSignal(t, gate.entered)
			if kind == "hot_removed" {
				// /new detaches the old state before it installs the next active session.
				defer e.beginRotationLifecycle(qxRoute)()
				e.cleanupInteractiveState(qxRoute)
				close(gate.release)
				qxUntil(t, func() bool { return !s.Busy() || len(a.started) > 0 })
				if len(a.started) > 0 {
					(<-a.started).s.finish("WRONG")
					qxUntil(t, func() bool { return !s.Busy() })
					t.Error("removed hot generation was recreated")
				}
				qxWaitReported(t, x)
				return
			}
			accepted := 0
			e.ReceiveMessage(gate, &Message{SessionKey: qxRoute, Platform: "test", Content: "HUMAN", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { accepted++ }})
			close(gate.release)
			if kind == "ok" {
				tfNext(t, a, "VISIBLE").s.finish("COPIED")
			}
			if accepted != 1 || tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) {
				t.Fatalf("cold visible window: accepted=%d replies=%q", accepted, p.getSent())
			}
			tfNext(t, a, "HUMAN").s.finish("DELIVERED")
			qxUntil(t, func() bool { return !s.Busy() })
			qxWaitReported(t, x)
			if len(a.started) != 0 || !tfSaw(p.tfPlatform, "DELIVERED") {
				t.Fatal("missing or duplicate tail")
			}
		})
	}
}

func qxTimer(t *testing.T, e *Engine, id, mode string) {
	t.Helper()
	store, err := NewTimerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	scheduler := NewTimerScheduler(store)
	scheduler.RegisterEngine("test", e)
	if err := store.Add(&TimerJob{ID: id, Project: "test", SessionKey: qxRoute, Prompt: id, Mode: mode}); err != nil {
		t.Fatal(err)
	}
	scheduler.executeJob(id)
	if j := store.Get(id); !j.Fired || j.LastError != "" {
		t.Fatalf("timer not queued: %+v", j)
	}
}

func TestQueueExecutorNewSessionDrainsTimersAfterStartFailure(t *testing.T) {
	e, p, a := qxEnv(t)
	var starts atomic.Int32
	e.agent = &controllableAgent{startSessionFn: func(ctx context.Context, id string) (AgentSession, error) {
		if starts.Add(1) == 2 {
			return nil, errors.New("first primary start failed")
		}
		return a.StartSession(ctx, id)
	}}
	active := e.sessions.GetOrCreateActive(qxRoute)
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	qxTimer(t, e, "FIRST", "")
	qxTimer(t, e, "SECOND", "")
	qxEndPatrol(t, x, side, active, a)
	if !active.Busy() {
		t.Fatalf("accepted SECOND stranded after startup failure, starts=%d replies=%q", starts.Load(), p.getSent())
	}
	tfNext(t, a, "SECOND").s.finish("DONE")
	qxUntil(t, func() bool { return !active.Busy() })
	if starts.Load() != 3 || !tfSaw(p.tfPlatform, e.i18n.T(MsgFailedToStartAgentSession)) || !tfSaw(p.tfPlatform, "DONE") {
		t.Fatalf("starts=%d replies=%q", starts.Load(), p.getSent())
	}
}

func TestQueueExecutorAcceptStableBinding(t *testing.T) {
	e, p, global := qxEnv(t)
	e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
	old := e.sessions.GetOrCreateActive(qxRoute)
	stale := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}}
	e.interactiveStates[qxRoute] = &interactiveState{platform: stale, logicalSessionID: old.ID, agentSession: &tfSession{a: global, events: make(chan Event, 2)}}
	dir := t.TempDir()
	a := &tfAgent{started: make(chan tfStart, 4)}
	sm := NewSessionManager(filepath.Join(dir, "sessions.json"))
	ws := e.workspacePool.GetOrCreate(dir)
	ws.mu.Lock()
	ws.agent, ws.sessions = a, sm
	ws.mu.Unlock()
	active := sm.GetOrCreateActive(qxRoute)
	e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", dir)
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	qxEndPatrol(t, x, side, active, a)
	if len(global.started) > 0 || len(stale.getSent()) != 0 || !tfSaw(p.tfPlatform, "PATROL-DONE") {
		t.Fatalf("stale route received reply: %q, bound: %q", stale.getSent(), p.getSent())
	}
}

type qxGraceful struct{ *tfSession }

func (*qxGraceful) CancelTurn() error { return nil }

func TestQueueExecutorAcceptAfterCancel(t *testing.T) {
	e, p, a := qxEnv(t)
	s1 := e.sessions.GetOrCreateActive(qxRoute)
	backend := &qxGraceful{&tfSession{a: a, events: make(chan Event, 4)}}
	e.interactiveStates[qxRoute] = &interactiveState{platform: p, logicalSessionID: s1.ID, agentSession: backend}
	tfSend(e, p.tfPlatform, "", "/stop")
	if qxPrimary(e) == nil || !backend.Alive() || e.sessions.LookupActive(qxRoute) != s1 {
		t.Fatal("/stop must keep cancellable backend")
	}
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	tfSend(e, p.tfPlatform, "", "/cancel")
	s2 := e.sessions.LookupActive(qxRoute)
	if s1 == s2 {
		t.Fatal("cancel did not switch")
	}
	qxEndPatrol(t, x, side, s1, a)
	x, side, _, _ = qxPatrol(t, e, a, qxRoute)
	qxEndPatrol(t, x, side, s2, a)
	qxUntil(t, func() bool { return !backend.Alive() })
}

type qxModeAgent struct {
	*tfAgent
	mode   atomic.Value
	mid    atomic.Int32
	reject string
}

func (a *qxModeAgent) GetMode() string { return a.mode.Load().(string) }
func (a *qxModeAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	as, err := a.tfAgent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &qxModeBackend{as.(*tfSession), a}, nil
}

type qxModeBackend struct {
	*tfSession
	owner *qxModeAgent
}

func (b *qxModeBackend) SetLiveMode(m string) bool {
	if m == b.owner.reject {
		return false
	}
	b.owner.mode.Store(m)
	return true
}
func (b *qxModeBackend) SendMidTurn(string, string, []ImageAttachment, []FileAttachment) error {
	b.owner.mid.Add(1)
	return nil
}
func TestQueueExecutorNewSessionDrainsTimersMode(t *testing.T) {
	for _, kind := range []string{"isolate", "restore_failed", "apply_failed", "unsupported"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			ma := &qxModeAgent{tfAgent: a}
			ma.mode.Store("default")
			if kind == "restore_failed" {
				ma.reject = "default"
			}
			if kind == "apply_failed" {
				ma.reject = "dontAsk"
			}
			if kind != "unsupported" {
				e.agent = ma
			}
			s := e.sessions.GetOrCreateActive(qxRoute)
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			qxTimer(t, e, "FIRST", "dontAsk")
			if kind != "isolate" {
				tfSend(e, p.tfPlatform, "", "PLAIN")
			}
			qxEndPatrol(t, x, side, s, a)
			if kind == "apply_failed" || kind == "unsupported" {
				tfNext(t, a, "PLAIN").s.finish("DELIVERED")
				qxUntil(t, func() bool { return !s.Busy() })
				for _, entry := range s.GetHistory(0) {
					if strings.Contains(entry.Content, "FIRST") {
						t.Fatal("rejected mode left an unsent input in history")
					}
				}
				if !tfSaw(p.tfPlatform, "dontAsk") {
					t.Fatalf("no mode failure: %q", p.getSent())
				}
				return
			}
			first := tfNext(t, a, "FIRST")
			if ma.GetMode() != "dontAsk" {
				t.Fatalf("first ran in %s", ma.GetMode())
			}
			if kind == "isolate" {
				tfSend(e, p.tfPlatform, "", "PLAIN")
				if ma.mid.Load() != 0 {
					t.Fatal("plain input injected during timer mode")
				}
				qxTimer(t, e, "SECOND", "acceptEdits")
				tfSend(e, p.tfPlatform, "", "LAST")
			}
			first.s.finish("ONE")
			if kind == "restore_failed" {
				qxUntil(t, func() bool { return !s.Busy() || len(a.started) > 0 })
				if len(a.started) != 0 || first.s.Alive() || !tfSaw(p.tfPlatform, "default") {
					t.Fatalf("mode not isolated after failed restore: %q", p.getSent())
				}
				return
			}
			for _, step := range []struct{ text, mode string }{{"PLAIN", "default"}, {"SECOND", "acceptEdits"}, {"LAST", "default"}} {
				start := tfNext(t, a, step.text)
				if ma.GetMode() != step.mode {
					t.Fatalf("%s ran in %s", step.text, ma.GetMode())
				}
				start.s.finish("OK")
			}
			qxUntil(t, func() bool { return !s.Busy() })
			if len(a.started) > 0 || ma.mid.Load() != 0 || ma.GetMode() != "default" {
				t.Fatal("mode leaked")
			}
		})
	}
}

func TestQueueExecutorAcceptDuringIdleClose(t *testing.T) {
	e, p, a := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	backend := &qxClosingBackend{&tfSession{a: a, events: make(chan Event, 4)}, make(chan struct{}), make(chan struct{})}
	st := &interactiveState{platform: p, logicalSessionID: s.ID, agentSession: backend, agentSessionIdleToken: 42}
	e.interactiveStates[qxRoute] = st
	done := make(chan struct{})
	go func() { defer close(done); e.cleanupInteractiveStateForIdleToken(qxRoute, st, 42, time.Minute) }()
	qxSignal(t, backend.entered)
	accepted := false
	e.ReceiveMessage(p, &Message{SessionKey: qxRoute, Platform: "test", Content: "INPUT", ReplyCtx: tfContext{"chat", "", "root"}, OnAccepted: func() { accepted = true }})
	close(backend.release)
	qxSignal(t, done)
	qxUntil(t, func() bool { return !s.Busy() })
	if accepted || !tfSaw(p.tfPlatform, e.i18n.T(MsgPreviousProcessing)) || len(a.started) != 0 {
		t.Fatalf("idle close accepted=%t replies=%q", accepted, p.getSent())
	}
}

func TestQueueExecutorAcceptMissingSharedDirectory(t *testing.T) {
	e, _, a := qxEnv(t)
	e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
	s := e.sessions.GetOrCreateActive(qxRoute)
	e.workspaceBindings.Bind(sharedWorkspaceBindingsKey, workspaceChannelKey("test", "chat"), "chat", filepath.Join(t.TempDir(), "missing"))
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	qxEndPatrol(t, x, side, s, a)
	if e.workspaceBindings.Lookup(sharedWorkspaceBindingsKey, workspaceChannelKey("test", "chat")) == nil {
		t.Fatal("shared binding was removed")
	}
}

type qxTemplateModeAgent struct {
	*tfAgent
	project, live atomic.Value
}

func (a *qxTemplateModeAgent) SetMode(v string) { a.project.Store(v) }
func (a *qxTemplateModeAgent) GetMode() string  { return a.project.Load().(string) }
func (a *qxTemplateModeAgent) PermissionModes() []PermissionModeInfo {
	return []PermissionModeInfo{{Key: "default", Name: "Default"}, {Key: "acceptEdits", Name: "Accept"}, {Key: "plan", Name: "Plan"}}
}
func (a *qxTemplateModeAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	s, err := a.tfAgent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &qxLiveSession{s.(*tfSession), a}, nil
}

type qxLiveSession struct {
	*tfSession
	agent *qxTemplateModeAgent
}

func (s *qxLiveSession) SetLiveMode(v string) bool { s.agent.live.Store(v); return true }
func (s *qxLiveSession) CurrentMode() string       { return s.agent.live.Load().(string) }

func TestQueueExecutorNewSessionDrainsTimersModeCommands(t *testing.T) {
	for _, cmd := range []string{"/mode default", "/ps RAW", "/btw RAW", "card"} {
		t.Run(strings.TrimPrefix(cmd, "/"), func(t *testing.T) {
			e, p, a := qxEnv(t)
			ma := &qxTemplateModeAgent{tfAgent: a}
			ma.SetMode("acceptEdits")
			ma.live.Store("acceptEdits")
			e.agent = ma
			s := e.sessions.GetOrCreateActive(qxRoute)
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			qxTimer(t, e, "OVERRIDE", "dontAsk")
			qxEndPatrol(t, x, side, s, a)
			timer := tfNext(t, a, "OVERRIDE")
			p.clearSent()
			if _, err := e.sessions.PrepareRotation(qxRoute, s.ID, "scheduled", "", "next"); err != nil {
				t.Fatal(err)
			}
			if cmd == "card" {
				card := e.handleCardNav("act:/mode default", qxRoute)
				if !qxModeSelected(card, "acceptEdits") || !strings.Contains(card.RenderText(), e.i18n.T(MsgTemporaryModeBusy)) {
					t.Error("busy mode card missing feedback or retry options")
				}
			} else {
				tfSend(e, p.tfPlatform, "", cmd)
			}
			if _, ok := e.sessions.PendingRotation(qxRoute, s.ID); !ok {
				t.Error("rejected command canceled rotation")
			}
			if err := e.sessions.CancelRotations(qxRoute, "test cleanup"); err != nil {
				t.Fatal(err)
			}
			if ma.live.Load() != "dontAsk" || ma.GetMode() != "acceptEdits" || len(a.started) > 0 || tfSaw(p.tfPlatform, e.i18n.T(MsgPsSent)) || (cmd != "card" && len(p.getSent()) == 0) {
				t.Errorf("command interfered with temporary mode: live=%v default=%s extra sends=%d replies=%q", ma.live.Load(), ma.GetMode(), len(a.started), p.getSent())
			}
			timer.s.finish("DONE")
			qxUntil(t, func() bool { return !s.Busy() })
			if ma.live.Load() != ma.GetMode() {
				t.Errorf("project and live mode disagree after restore")
			}
			tfSend(e, p.tfPlatform, "", "/mode default")
			if ma.live.Load() != "default" || ma.GetMode() != "default" {
				t.Fatal("mode change after completion rejected")
			}
		})
	}
}

func TestQueueExecutorNewSessionDrainsTimersModeNoTail(t *testing.T) {
	for _, saved := range []string{"", "saved"} {
		t.Run("id_"+saved, func(t *testing.T) {
			e, p, a := qxEnv(t)
			active := e.sessions.GetOrCreateActive(qxRoute)
			active.SetAgentSessionID(saved, "test")
			e.sessions.Save()
			var cold *tfSession
			e.agent = &controllableAgent{startSessionFn: func(ctx context.Context, id string) (AgentSession, error) {
				as, err := a.StartSession(ctx, id)
				cold = as.(*tfSession)
				return as, err
			}}
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			qxTimer(t, e, "NO-TAIL", "dontAsk")
			qxEndPatrol(t, x, side, active, a)
			if cold == nil || cold == side.s || cold.Alive() || qxPrimary(e) != nil || !tfSaw(p.tfPlatform, "dontAsk") {
				t.Fatalf("unused mode backend leaked, replies=%q", p.getSent())
			}
			disk := NewSessionManager(e.sessions.StorePath()).LookupActive(qxRoute)
			if active.GetAgentSessionID() != saved || disk.GetAgentSessionID() != saved {
				t.Fatalf("unsent input changed session ID: memory=%q disk=%q want %q", active.GetAgentSessionID(), disk.GetAgentSessionID(), saved)
			}
		})
	}
}

func TestDrainPendingMessagesDropsOldTurnMarker(t *testing.T) {
	e, _, a := qxEnv(t)
	ma := &qxModeAgent{tfAgent: a}
	ma.mode.Store("default")
	e.agent = ma
	s := e.sessions.GetOrCreateActive(qxRoute)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
	_, code, err := x.accept(queueTurnRequest{ItemID: "head", Project: "test", SessionKey: qxRoute, Prompt: "HEAD"})
	if err != nil || code != http.StatusAccepted {
		t.Fatal(code, err)
	}
	head := tfNext(t, a, "HEAD")
	old := e.queueSessionSnapshot()[qxRoute]
	qxTimer(t, e, "NEXT", "dontAsk")
	head.s.finish("DONE")
	timer := tfNext(t, a, "NEXT")
	qxWaitReported(t, x)
	row := e.queueSessionSnapshot()[qxRoute]
	req := queueSessionStopRequest{Project: "test", SessionKey: qxRoute, TurnStartedAt: *old.TurnStartedAt, LastEventAt: *row.LastEventAt}
	if code, _ := x.stopSession(t.Context(), req); code != http.StatusConflict {
		t.Fatal("old stop accepted")
	}
	req.TurnStartedAt = *row.TurnStartedAt
	if code, err := x.stopSession(t.Context(), req); code != http.StatusAccepted {
		timer.s.finish("END")
		t.Errorf("current timer stop refused %d %v", code, err)
	}
	qxUntil(t, func() bool { return !s.Busy() })
}

type qxGoalAgent struct {
	*tfAgent
	primary *qxQueuedGoalBackend
}

func (*qxGoalAgent) SupportsGoalMode() bool { return true }
func (a *qxGoalAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	if a.count.Load() == 0 {
		return a.tfAgent.StartSession(ctx, id)
	}
	return a.primary, nil
}

type qxTyping struct {
	*tqPlatform
	entered, release chan struct{}
}

func (p *qxTyping) StartTyping(context.Context, any) func() {
	close(p.entered)
	<-p.release
	return func() {}
}

type qxQueuedGoalBackend struct {
	*goalTestSession
	enqueued atomic.Int32
}

func (s *qxQueuedGoalBackend) EnqueueMidTurn(DeferredMessage) error { s.enqueued.Add(1); return nil }
func (s *qxQueuedGoalBackend) PendingMidTurnMessages() int          { return 0 }
func (s *qxQueuedGoalBackend) ClearMidTurnMessages() int            { return 0 }

func TestQueueExecutorNewSessionDrainsTimersGoalClear(t *testing.T) {
	for _, auto := range []bool{false, true} {
		kind := "clear"
		if auto {
			kind = "auto"
		}
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			goal := &qxQueuedGoalBackend{goalTestSession: &goalTestSession{queuingAgentSession: newQueuingSession("main"), setStarted: make(chan struct{}), allowSet: make(chan struct{})}}
			e.SetGoalModeAlways(auto)
			input := "/goal OLD"
			if auto {
				input = "AUTO"
			}
			close(goal.allowSet)
			e.agent = &qxGoalAgent{a, goal}
			s := e.sessions.GetOrCreateActive(qxRoute)
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			gate := &qxTyping{p, make(chan struct{}), make(chan struct{})}
			e.ReceiveMessage(gate, &Message{Platform: "test", SessionKey: qxRoute, Content: input, MessageID: "goal", ReplyCtx: tfContext{"chat", "", "root"}})
			side.s.finish("DONE")
			qxSignal(t, gate.entered)
			if !auto {
				tfSend(e, p.tfPlatform, "", "/goal clear")
			}
			close(gate.release)
			qxUntil(t, func() bool {
				select {
				case <-goal.setStarted:
					return true
				default:
					return !s.Busy() || goal.enqueued.Load() > 0
				}
			})
			select {
			case <-goal.setStarted:
				goal.events <- Event{Type: EventResult, Content: "WRONG", Done: true}
				if !auto {
					t.Error("cleared goal was started")
				}
			default:
				if goal.enqueued.Load() > 0 {
					goal.events <- Event{Type: EventResult, Content: "WRONG", Done: true}
					t.Error("cold goal entered deferred queue")
				}
			}
			qxUntil(t, func() bool { return !s.Busy() })
			qxWaitReported(t, x)
			want := 0
			if auto {
				want = 1
			}
			if _, _, sets := goal.state(); sets != want {
				t.Fatalf("SetGoal calls=%d want %d", sets, want)
			}
		})
	}
}

func qxModeSelected(c *Card, mode string) bool {
	if c != nil {
		for _, el := range c.Elements {
			if sel, ok := el.(CardSelect); ok && len(sel.Options) == 3 && sel.InitValue == "act:/mode "+mode {
				return true
			}
		}
	}
	return false
}

func TestQueueExecutorModeCardOwnership(t *testing.T) {
	e, _, a := qxEnv(t)
	e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
	dir := normalizeWorkspacePath(t.TempDir())
	ma := &qxTemplateModeAgent{tfAgent: a}
	ma.SetMode("acceptEdits")
	sm := NewSessionManager(filepath.Join(dir, "sessions.json"))
	ws := e.workspacePool.GetOrCreate(dir)
	ws.agent, ws.sessions = ma, sm
	e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", dir)
	next := sm.GetOrCreateActive(qxRoute)
	next.AddHistory("user", "KEEP")
	next.SetAgentSessionID("saved", "test")
	old := sm.NewSession(qxRoute, "old")
	backend := &qxClosingBackend{&tfSession{a: a, events: make(chan Event)}, make(chan struct{}), make(chan struct{})}
	e.interactiveStates[dir+":"+qxRoute] = &interactiveState{agentSession: backend, logicalSessionID: old.ID}
	if !qxModeSelected(e.handleCardNav("nav:/mode", qxRoute), "acceptEdits") {
		t.Error("wrong workspace mode on open")
	}
	done := make(chan *Card, 1)
	go func() { done <- e.handleCardNav("act:/mode plan", qxRoute) }()
	qxSignal(t, backend.entered)
	_, err := sm.SwitchSession(qxRoute, next.ID)
	close(backend.release)
	card := <-done
	if err != nil {
		t.Fatal(err)
	}
	if !qxModeSelected(card, "plan") || ma.GetMode() != "plan" {
		t.Error("card did not reflect workspace mode")
	}
	if next.GetAgentSessionID() != "saved" || len(next.GetHistory(1)) != 1 {
		t.Fatal("old mode card erased replacement session")
	}
}

func TestQueueExecutorModeCommandDirectory(t *testing.T) {
	for _, kind := range []string{"cd", "forced"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			e.SetMultiWorkspace(t.TempDir(), filepath.Join(t.TempDir(), "bindings.json"))
			dir, bound := normalizeWorkspacePath(t.TempDir()), normalizeWorkspacePath(t.TempDir())
			ma := &qxTemplateModeAgent{tfAgent: a}
			ma.SetMode("acceptEdits")
			ws := e.workspacePool.GetOrCreate(dir)
			ws.agent, ws.sessions = ma, NewSessionManager("")
			e.workspaceBindings.Bind("project:test", workspaceChannelKey("test", "chat"), "chat", bound)
			wb := e.workspacePool.GetOrCreate(bound)
			wb.agent, wb.sessions = a, NewSessionManager("")
			if kind == "forced" {
				e.bindSendWorkDir(qxRoute, dir)
			} else {
				e.SetProjectStateStore(NewProjectStateStore(filepath.Join(t.TempDir(), "state.json")))
				e.projectState.SetWorkspaceDirOverride(bound+":"+qxRoute, dir)
			}
			e.interactiveStates[dir+":"+qxRoute] = &interactiveState{modeOverrideActive: true}
			e.ReceiveMessage(p, &Message{Platform: "test", ChannelKey: "chat", SessionKey: qxRoute, Content: "/mode default", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
			if !tfSaw(p.tfPlatform, e.i18n.T(MsgTemporaryModeBusy)) || ma.GetMode() != "acceptEdits" {
				t.Errorf("missed active mode at %s, replies=%v", kind, p.getSent())
			}
			c := e.handleCardNav("act:/mode default", qxRoute)
			if !qxModeSelected(c, "acceptEdits") || !strings.Contains(c.RenderText(), e.i18n.T(MsgTemporaryModeBusy)) {
				t.Error("card missed effective workspace")
			}
		})
	}
}

type qxClearGate struct {
	*tqPlatform
	reply   chan struct{}
	release chan struct{}
	seen    atomic.Bool
}

func (p *qxClearGate) Reply(ctx context.Context, r any, body string) error {
	if !p.seen.Swap(true) {
		close(p.reply)
		<-p.release
	}
	return p.tqPlatform.Reply(ctx, r, body)
}

func TestQueueExecutorNewSessionDrainsTimersClearBeforeStart(t *testing.T) {
	for _, kind := range []string{"cold", "saved", "dequeued", "switch"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			goal := &qxQueuedGoalBackend{goalTestSession: &goalTestSession{queuingAgentSession: newQueuingSession("main"), setStarted: make(chan struct{}), allowSet: make(chan struct{})}}
			close(goal.allowSet)
			e.agent = &qxGoalAgent{a, goal}
			s := e.sessions.GetOrCreateActive(qxRoute)
			if kind == "saved" {
				s.SetAgentSessionID("saved", "test")
			}
			x, side, _, _ := qxPatrol(t, e, a, qxRoute)
			tfSend(e, p.tfPlatform, "", "/goal OLD")
			qxTimer(t, e, "KEEP", "")
			state := qxPrimary(e)
			state.mu.Lock()
			if len(state.pendingMessages) != 2 || !state.pendingMessages[0].goalObjective {
				state.mu.Unlock()
				t.Fatal("missing cold goal or timer")
			}
			q := state.pendingMessages[0]
			if kind == "dequeued" {
				state.pendingMessages = state.pendingMessages[1:]
			}
			state.mu.Unlock()
			if kind == "switch" {
				gate := &qxClearGate{tqPlatform: p, reply: make(chan struct{}), release: make(chan struct{})}
				done := make(chan struct{})
				go func() {
					defer close(done)
					e.ReceiveMessage(gate, &Message{Platform: "test", SessionKey: qxRoute, Content: "/goal clear", ReplyCtx: tfContext{"chat", "", "root"}})
				}()
				qxSignal(t, gate.reply)
				next := e.sessions.NewSession(qxRoute, "next")
				fresh := &interactiveState{placeholder: true, logicalSessionID: next.ID, pendingMessages: []queuedMessage{{content: "NEW", goalObjective: true, platform: p}}}
				e.interactiveMu.Lock()
				e.interactiveStates[qxRoute] = fresh
				e.interactiveMu.Unlock()
				close(gate.release)
				<-done
				if len(fresh.pendingMessages) != 1 || fresh.goalSeq != 0 {
					t.Error("clear crossed generations")
				}
			} else {
				tfSend(e, p.tfPlatform, "", "/goal clear")
			}
			state.mu.Lock()
			cleared := state.goalSeq != q.goalSeq && len(state.pendingMessages) == 1 && strings.Contains(state.pendingMessages[0].content, "KEEP")
			state.mu.Unlock()
			if !cleared {
				t.Error("cold clear did not invalidate old goal while retaining timer")
			}
			if kind == "switch" || !cleared {
				e.cleanupInteractiveState(qxRoute)
				side.s.finish("DONE")
			} else {
				side.s.finish("DONE")
				qxUntil(t, func() bool {
					goal.sendMu.Lock()
					defer goal.sendMu.Unlock()
					return len(goal.sendCalls) == 1 && strings.Contains(goal.sendCalls[0], "KEEP")
				})
				goal.events <- Event{Type: EventResult, Content: "OK", Done: true}
				if _, _, sets := goal.state(); sets != 0 {
					t.Error("cleared goal started")
				}
			}
			qxUntil(t, func() bool { return !s.Busy() })
			qxWaitReported(t, x)
		})
	}
}

func TestDrainPendingMessagesNewDuringTyping(t *testing.T) {
	e, p, a := qxEnv(t)
	ma := &qxModeAgent{tfAgent: a}
	ma.mode.Store("default")
	e.agent = ma
	s := e.sessions.GetOrCreateActive(qxRoute)
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	qxTimer(t, e, "MODE", "dontAsk")
	qxEndPatrol(t, x, side, s, a)
	first := tfNext(t, a, "MODE")
	gate := &qxTyping{p, make(chan struct{}), make(chan struct{})}
	e.ReceiveMessage(gate, &Message{SessionKey: qxRoute, Platform: "test", MessageID: "human", Content: "NEXT", ReplyCtx: tfContext{"chat", "", "root"}})
	first.s.finish("DONE")
	qxSignal(t, gate.entered)
	tfNext(t, a, "NEXT")
	tfSend(e, p.tfPlatform, "", "/new")
	close(gate.release)
	qxUntil(t, func() bool { return !s.Busy() })
	if e.sessions.LookupActive(qxRoute) == s {
		t.Fatal("expected a replacement session")
	}
}

func TestQueueExecutorAcceptUncertainRotation(t *testing.T) {
	for _, receipt := range []string{"in_flight", "uncertain"} {
		t.Run(receipt, func(t *testing.T) {
			e, _, a := qxEnv(t)
			old := e.sessions.GetOrCreateActive(qxRoute)
			op, err := e.sessions.PrepareRotation(qxRoute, old.ID, "roll", "", "handoff")
			if err != nil {
				t.Fatal(err)
			}
			fresh, err := e.sessions.CommitRotation(op)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.sessions.SetFirstInputState(fresh, receipt); err != nil {
				t.Fatal(err)
			}
			e.sessions = NewSessionManager(e.sessions.StorePath())
			active := e.sessions.LookupActive(qxRoute)
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
			_, code, _ := x.accept(queueTurnRequest{ItemID: "side", Project: "test", SessionKey: qxRoute, NewSession: true, Prompt: "PATROL"})
			if code == http.StatusAccepted {
				tfNext(t, a, "PATROL").s.finish("DONE")
				qxWaitReported(t, x)
			}
			if code != http.StatusConflict || active.Busy() || qxPrimary(e) != nil || active.FirstInput().State != receipt {
				t.Fatalf("admitted ambiguous receipt %q, code=%d", receipt, code)
			}
		})
	}
}

func TestDrainPendingMessagesRecoveryClear(t *testing.T) {
	e, p, a := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	if !s.TryLock() {
		t.Fatal("busy")
	}
	st := &interactiveState{platform: p, rotationRecovery: true, logicalSessionID: s.ID, agent: a, rotationRouteKey: qxRoute}
	e.interactiveStates[qxRoute] = st
	// Start the recovery consumer with a single goal. Block its ownership
	// recheck so /goal clear removes the last item before dequeue.
	goal := &qxQueuedGoalBackend{goalTestSession: &goalTestSession{queuingAgentSession: newQueuingSession("main")}}
	e.agent = &qxGoalAgent{a, goal}
	tfSend(e, p.tfPlatform, "", "/goal OLD")
	e.rotationMu.Lock()
	done := make(chan bool, 1)
	go func() { done <- e.drainPendingMessages(st, s, e.sessions, qxRoute) }()
	qxWaitCallers(t, "drainPendingMessages", 1)
	tfSend(e, p.tfPlatform, "", "/goal clear")
	e.rotationMu.Unlock()
	if !<-done {
		s.Unlock()
		t.Fatal("recovery returned without closing the enqueue/unlock window")
	}
	qxUntil(t, func() bool { return !s.Busy() })
	if len(a.started) != 0 {
		t.Error("canceled recovery sent a goal")
	}
	if got := qxPrimary(e); got != nil {
		t.Fatalf("empty rotationRecovery shell leaked after release: %+v", got)
	}
	if !e.sessions.DeleteByID(s.ID) {
		t.Fatal("DeleteByID failed")
	}
	s2 := e.sessions.GetOrCreateActive(qxRoute)
	e.agent = a
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
	if _, code, err := x.accept(queueTurnRequest{ItemID: "q_s2", Project: "test", SessionKey: qxRoute, Prompt: "S2-AFTER", NewSession: true}); err != nil || code != http.StatusAccepted {
		t.Fatalf("s2 accept after empty recovery cleanup: code=%d err=%v (409 regression)", code, err)
	}
	tfNext(t, a, "S2-AFTER").s.finish("S2-DONE")
	qxWaitReported(t, x)
	qxUntil(t, func() bool { return !s2.Busy() })
}

type qxLateResult struct {
	*tfSession
	entered, release chan struct{}
	blocked          atomic.Bool
}

func (b *qxLateResult) CurrentSessionID() string {
	if !b.blocked.Swap(true) {
		close(b.entered)
		<-b.release
	}
	return "old"
}

func TestDrainPendingMessagesResultAfterNew(t *testing.T) {
	e, p, a := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	if !s.TryLock() {
		t.Fatal("busy")
	}
	b := &qxLateResult{tfSession: &tfSession{a: a, events: make(chan Event, 2)}, entered: make(chan struct{}), release: make(chan struct{})}
	state := &interactiveState{agentSession: b, logicalSessionID: s.ID, platform: p, replyCtx: tfContext{"chat", "", "root"}}
	e.interactiveStates[qxRoute] = state
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer s.Unlock()
		e.processInteractiveEvents(state, s, e.sessions, qxRoute, "OLD", time.Now(), nil, nil, state.replyCtx)
	}()
	b.finish("late result")
	qxSignal(t, b.entered)
	tfSend(e, p.tfPlatform, "", "/new")
	close(b.release)
	qxSignal(t, done)
	disk := NewSessionManager(e.sessions.StorePath()).sessions[s.ID]
	if disk == nil || disk.GetAgentSessionID() != "" || len(disk.GetHistory(1)) != 0 || s.GetAgentSessionID() != "" || len(s.GetHistory(1)) != 0 || e.sessions.LookupActive(qxRoute) == s {
		t.Fatal("late result restored old session ID or history")
	}
}

func TestScheduledPromptCronReacquireEmpty(t *testing.T) {
	e, _, _ := qxEnv(t)
	e.agent = &controllableAgent{startSessionFn: func(context.Context, string) (AgentSession, error) { return nil, errors.New("failed startup") }}
	s := e.sessions.GetOrCreateActive(qxRoute)
	if !s.TryLock() {
		t.Fatal("busy")
	}
	silent := true
	done := make(chan error, 1)
	func() {
		e.rotationMu.Lock()
		defer e.rotationMu.Unlock()
		go func() {
			done <- e.ExecuteCronJob(&CronJob{ID: "late", SessionKey: qxRoute, SessionMode: "reuse", Prompt: "LATE", Silent: &silent})
		}()
		qxWaitCallers(t, "retryReleasedQueue", 1)
		s.UnlockWithoutUpdate()
	}()
	if err := <-done; err == nil || !strings.Contains(err.Error(), "empty response") {
		t.Fatalf("empty reacquired cron = %v", err)
	}
}

type qxCloseMode struct{ *tfSession }

func (b *qxCloseMode) SetLiveMode(string) bool { return b.Alive() }
func TestScheduledPromptModeToolLimit(t *testing.T) {
	e, p, a := qxEnv(t)
	e.SetMaxToolStepsPerTurn(1)
	e.agent = &controllableAgent{startSessionFn: func(ctx context.Context, id string) (AgentSession, error) {
		b, err := a.StartSession(ctx, id)
		return &qxCloseMode{b.(*tfSession)}, err
	}}
	s := e.sessions.GetOrCreateActive(qxRoute)
	done := make(chan error, 1)
	silent := true
	go func() {
		done <- e.ExecuteTimerJob(&TimerJob{ID: "limit", SessionKey: qxRoute, Prompt: "FIRST", SessionMode: "reuse", Mode: "dontAsk", Silent: &silent})
	}()
	turn := tfNext(t, a, "FIRST")
	tfSend(e, p.tfPlatform, "", "KEEP")
	for range 2 {
		turn.s.events <- Event{Type: EventToolUse, ToolName: "fixture"}
	}
	if err := <-done; !errors.Is(err, ErrToolStepLimit) {
		t.Fatalf("mode restore masked tool limit: %v", err)
	}
	tfNext(t, a, "KEEP").s.finish("OK")
	qxUntil(t, func() bool { return !s.Busy() })
}

type qxInvalidResume struct{ *qxModeAgent }

func (*qxInvalidResume) ValidateSessionID(context.Context, string) bool { return false }
func TestQueueExecutorNewSessionDrainsTimersNamedFallback(t *testing.T) {
	e, _, a := qxEnv(t)
	ma := &qxModeAgent{tfAgent: a}
	ma.mode.Store("default")
	e.agent = &qxInvalidResume{ma}
	s := e.sessions.GetOrCreateActive(qxRoute)
	s.SetName("named")
	s.SetAgentSessionID("invalid", "test")
	e.sessions.Save()
	x, side, _, _ := qxPatrol(t, e, a, qxRoute)
	qxTimer(t, e, "FRESH", "dontAsk")
	qxEndPatrol(t, x, side, s, a)
	turn := tfNext(t, a, "FRESH")
	turn.s.finish("OK")
	qxUntil(t, func() bool { return !s.Busy() })
	disk := NewSessionManager(e.sessions.StorePath())
	if name := disk.GetSessionName(turn.s.id); name != "named" {
		t.Fatalf("fresh ID %s lost name: %q", turn.s.id, name)
	}
}

type qxGateModeSession struct {
	*tfSession
	mode    string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *qxGateModeSession) SetLiveMode(mode string) bool {
	if mode == b.mode {
		b.once.Do(func() {
			close(b.entered)
			<-b.release
		})
	}
	return true
}

type qxGateTypingPlatform struct {
	*tqPlatform
	target  any
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *qxGateTypingPlatform) StartTyping(_ context.Context, replyCtx any) func() {
	if replyCtx == p.target {
		p.once.Do(func() {
			close(p.entered)
			<-p.release
		})
	}
	return func() {}
}

func TestScheduledPromptModeNewDoesNotWriteClearedHistory(t *testing.T) {
	assertCleanAfterNew := func(t *testing.T, e *Engine, p *tqPlatform, old *Session, a *tfAgent, forbiddenPrompt string) {
		t.Helper()
		qxUntil(t, func() bool { return !old.Busy() })
		disk := NewSessionManager(e.sessions.StorePath()).sessions[old.ID]
		if disk == nil {
			t.Fatalf("old session %s missing on disk", old.ID)
		}
		if old.GetAgentSessionID() != "" || len(old.GetHistory(1)) != 0 ||
			disk.GetAgentSessionID() != "" || len(disk.GetHistory(1)) != 0 {
			t.Fatalf("cleared session polluted after /new: mem=(id=%q hist=%d) disk=(id=%q hist=%d)",
				old.GetAgentSessionID(), len(old.GetHistory(10)), disk.GetAgentSessionID(), len(disk.GetHistory(10)))
		}
		if e.sessions.LookupActive(qxRoute) == old {
			t.Fatal("active session did not advance after /new")
		}
		select {
		case turn := <-a.started:
			if strings.Contains(turn.prompt, forbiddenPrompt) {
				t.Fatalf("detached turn was still sent to backend: %q", turn.prompt)
			}
		default:
		}
		for _, sent := range p.getSent() {
			if strings.Contains(sent, "Error:") || strings.Contains(sent, "错误") {
				t.Fatalf("unexpected error reply after /new: %q", sent)
			}
		}
		tfSend(e, p.tfPlatform, "", "AFTER_NEW")
		after := tfNext(t, a, "AFTER_NEW")
		after.s.finish("NEW_OK")
		fresh := e.sessions.LookupActive(qxRoute)
		qxUntil(t, func() bool { return !fresh.Busy() })
	}

	t.Run("cold_direct", func(t *testing.T) {
		e, p, a := qxEnv(t)
		entered, release := make(chan struct{}), make(chan struct{})
		var gated *qxGateModeSession
		e.agent = &controllableAgent{startSessionFn: func(ctx context.Context, id string) (AgentSession, error) {
			b, err := a.StartSession(ctx, id)
			if err != nil {
				return nil, err
			}
			if gated == nil {
				gated = &qxGateModeSession{tfSession: b.(*tfSession), mode: "dontAsk", entered: entered, release: release}
				return gated, nil
			}
			return b, nil
		}}
		old := e.sessions.GetOrCreateActive(qxRoute)
		silent := true
		done := make(chan error, 1)
		go func() {
			done <- e.ExecuteTimerJob(&TimerJob{ID: "cold-new", SessionKey: qxRoute, Prompt: "COLD_MODE", SessionMode: "reuse", Mode: "dontAsk", Silent: &silent})
		}()
		qxSignal(t, entered)
		tfSend(e, p.tfPlatform, "", "/new")
		close(release)
		<-done
		assertCleanAfterNew(t, e, p, old, a, "COLD_MODE")
	})

	t.Run("hot_drain", func(t *testing.T) {
		e, p, a := qxEnv(t)
		entered, release := make(chan struct{}), make(chan struct{})
		var gated *qxGateModeSession
		e.agent = &controllableAgent{startSessionFn: func(ctx context.Context, id string) (AgentSession, error) {
			b, err := a.StartSession(ctx, id)
			if err != nil {
				return nil, err
			}
			if gated == nil {
				gated = &qxGateModeSession{tfSession: b.(*tfSession), mode: "dontAsk", entered: entered, release: release}
				return gated, nil
			}
			return b, nil
		}}
		old := e.sessions.GetOrCreateActive(qxRoute)
		tfSend(e, p.tfPlatform, "", "MAIN")
		mainTurn := tfNext(t, a, "MAIN")
		silent := true
		if err := e.ExecuteTimerJob(&TimerJob{ID: "hot-new", SessionKey: qxRoute, Prompt: "HOT_MODE", SessionMode: "reuse", Mode: "dontAsk", Silent: &silent}); !errors.Is(err, ErrQueuedForBusySession) {
			t.Fatalf("expected queued timer, got %v", err)
		}
		mainTurn.s.finish("MAIN_DONE")
		qxSignal(t, entered)
		tfSend(e, p.tfPlatform, "", "/new")
		close(release)
		assertCleanAfterNew(t, e, p, old, a, "HOT_MODE")
	})

	t.Run("inline_queued", func(t *testing.T) {
		e, p, a := qxEnv(t)
		entered, release := make(chan struct{}), make(chan struct{})
		gp := &qxGateTypingPlatform{tqPlatform: p, target: "rc-inline", entered: entered, release: release}
		e.platforms = []Platform{gp}
		old := e.sessions.GetOrCreateActive(qxRoute)
		e.handleMessage(gp, &Message{SessionKey: qxRoute, Platform: "test", MessageID: "MAIN", Content: "MAIN", ReplyCtx: "rc-main"})
		mainTurn := tfNext(t, a, "MAIN")
		e.handleMessage(gp, &Message{SessionKey: qxRoute, Platform: "test", MessageID: "INLINE", Content: "INLINE_Q", ReplyCtx: "rc-inline"})
		qxUntil(t, func() bool {
			st := qxPrimary(e)
			if st == nil {
				return false
			}
			st.mu.Lock()
			defer st.mu.Unlock()
			return len(st.pendingMessages) == 1
		})
		mainTurn.s.finish("MAIN_DONE")
		qxSignal(t, entered)
		e.handleMessage(gp, &Message{SessionKey: qxRoute, Platform: "test", Content: "/new", ReplyCtx: "rc-new"})
		close(release)
		assertCleanAfterNew(t, e, p, old, a, "INLINE_Q")
	})
}

func TestCommitForegroundTurnDeleteByIDRejectsAndCleansOrphan(t *testing.T) {
	e, p, a := qxEnv(t)
	s1 := e.sessions.GetOrCreateActive(qxRoute)
	tfSend(e, p.tfPlatform, "", "FIRST")
	firstTurn := tfNext(t, a, "FIRST")
	firstTurn.s.finish("FIRST_DONE")
	qxUntil(t, func() bool { return s1.TryLock() && func() bool { s1.Unlock(); return true }() })

	st := qxPrimary(e)
	if st == nil {
		t.Fatal("expected live primary interactive state")
	}
	st.mu.Lock()
	backend := st.agentSession
	st.mu.Unlock()
	if backend == nil {
		t.Fatal("expected live backend")
	}
	histBefore := len(s1.GetHistory(0))

	if !e.sessions.DeleteByID(s1.ID) {
		t.Fatal("DeleteByID failed")
	}
	if ok := e.commitForegroundTurn(qxRoute, st, backend, s1, e.sessions, "", "AFTER_DELETE", false, false); ok {
		t.Fatal("expected commitForegroundTurn to reject deleted session")
	}
	if len(s1.GetHistory(0)) != histBefore {
		t.Fatalf("deleted session history mutated: before=%d after=%d", histBefore, len(s1.GetHistory(0)))
	}
	if !st.isStopped() {
		t.Fatal("expected orphaned interactive state to be stopped and cleaned up")
	}
	if got := qxPrimary(e); got != nil {
		t.Fatalf("expected interactiveStates entry removed, got %+v", got)
	}
	if backend.Alive() {
		t.Fatal("expected orphaned backend closed")
	}
}

func TestCommitForegroundTurnNamedSessionPersistsNameOutsideLock(t *testing.T) {
	e, p, a := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	s.SetName("named-patrol")
	backend, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	st := &interactiveState{
		agentSession: backend,
		agent:        a,
		platform:     p,
		replyCtx:     "rc-named",
		stopCh:       make(chan struct{}),
	}
	e.interactiveMu.Lock()
	e.interactiveStates[qxRoute] = st
	e.interactiveMu.Unlock()
	t.Cleanup(func() { e.cleanupInteractiveState(qxRoute, st) })

	if ok := e.commitForegroundTurn(qxRoute, st, backend, s, e.sessions, a.Name(), "HELLO_NAMED", false, true); !ok {
		t.Fatal("expected commitForegroundTurn to succeed")
	}
	wantID := backend.CurrentSessionID()
	if got := s.GetAgentSessionID(); got != wantID {
		t.Fatalf("agent session id = %q, want %q", got, wantID)
	}
	if got := e.sessions.GetSessionName(wantID); got != "named-patrol" {
		t.Fatalf("session name = %q, want %q", got, "named-patrol")
	}
	reloaded := NewSessionManager(e.sessions.storePath)
	if got := reloaded.GetSessionName(wantID); got != "named-patrol" {
		t.Fatalf("reloaded session name = %q, want %q", got, "named-patrol")
	}
	rs := reloaded.GetOrCreateActive(qxRoute)
	if hist := rs.GetHistory(0); len(hist) != 1 || hist[0].Content != "HELLO_NAMED" {
		t.Fatalf("reloaded history = %+v, want [HELLO_NAMED]", hist)
	}
}

func TestBeginInputModeReturnsSentinelOnDetachAndShutdown(t *testing.T) {
	e, p, a := qxEnv(t)
	b, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	rel := make(chan struct{})
	close(rel)
	ms := &qxGateModeSession{tfSession: b.(*tfSession), mode: "dontAsk", entered: make(chan struct{}), release: rel}
	st := &interactiveState{
		agentSession: ms,
		agent:        a,
		platform:     p,
		replyCtx:     "rc-mode",
		stopCh:       make(chan struct{}),
	}

	// 1. Stopped state returns errTurnDetached (never MsgQueuedModeFailed).
	st.markStopped()
	if _, err := e.beginInputMode(qxRoute, st, ms, "dontAsk", true); !errors.Is(err, errTurnDetached) {
		t.Fatalf("stopped LiveModeSwitcher err = %v, want errTurnDetached", err)
	}
	if _, err := e.beginInputMode(qxRoute, st, b, "dontAsk", true); !errors.Is(err, errTurnDetached) {
		t.Fatalf("stopped plain backend err = %v, want errTurnDetached", err)
	}

	// 2. Active state with Engine.Stop returns errDrainCanceled, and restore skips SetLiveMode.
	st2 := &interactiveState{
		agentSession: ms,
		agent:        a,
		platform:     p,
		replyCtx:     "rc-mode2",
		stopCh:       make(chan struct{}),
	}
	e.interactiveMu.Lock()
	e.interactiveStates[qxRoute] = st2
	e.interactiveMu.Unlock()
	restore, err := e.beginInputMode(qxRoute, st2, ms, "dontAsk", true)
	if err != nil || restore == nil {
		t.Fatalf("active beginInputMode failed: restore=%v err=%v", restore != nil, err)
	}
	e.cancel()
	if err := restore(); err != nil {
		t.Fatalf("restore after cancel should not fail, got %v", err)
	}
	if _, err := e.beginInputMode(qxRoute, st2, ms, "dontAsk", true); !errors.Is(err, errDrainCanceled) {
		t.Fatalf("canceled err = %v, want errDrainCanceled", err)
	}
}

func TestChannelClosedAfterNewDoesNotWritePartialHistory(t *testing.T) {
	e, p, a := qxEnv(t)
	old := e.sessions.GetOrCreateActive(qxRoute)
	tfSend(e, p.tfPlatform, "", "STREAM_TURN")
	turn := tfNext(t, a, "STREAM_TURN")

	// Emit partial assistant output so len(textParts) > 0 when channel closes.
	turn.s.events <- Event{Type: EventText, Content: "PARTIAL_SECRET"}
	// Wait briefly until processInteractiveEvents drains EventText into textParts.
	qxUntil(t, func() bool { return len(turn.s.events) == 0 })
	time.Sleep(15 * time.Millisecond)

	// Concurrently run /new (which stops state, closes backend events, and clears old history).
	tfSend(e, p.tfPlatform, "", "/new")

	// Verify old session stays clean both in memory and after disk reload, and no residual partial text leaked.
	qxUntil(t, func() bool { return e.sessions.LookupActive(qxRoute) != old })
	time.Sleep(25 * time.Millisecond)
	if hist := old.GetHistory(0); len(hist) != 0 {
		t.Fatalf("cleared old session history polluted on channelClosed: %+v", hist)
	}
	reloaded := NewSessionManager(e.sessions.storePath)
	if rs := reloaded.FindByID(old.ID); rs != nil && len(rs.GetHistory(0)) != 0 {
		t.Fatalf("reloaded cleared old session history polluted: %+v", rs.GetHistory(0))
	}
	for _, msg := range p.getSent() {
		if strings.Contains(msg, "PARTIAL_SECRET") {
			t.Fatalf("unexpected residual partial reply sent after /new: %q", msg)
		}
	}

	// Deterministic direct check that genuinely enters processInteractiveEvents and
	// reaches channelClosed: st2 starts active (stopped: false) on an unbuffered events
	// channel so delivering EventText synchronizes with the event loop. DeleteByID then
	// revokes active ownership WITHOUT closing stopCh, and closing the events channel
	// deterministically executes channelClosed, which must skip history/reply and clean up st2.
	old2 := e.sessions.GetOrCreateActive(qxRoute)
	old2.ClearHistory()
	e.sessions.Save()
	evCh2 := make(chan Event)
	b2 := &tfSession{id: "closed-after-delete", a: a, events: evCh2}
	st2 := &interactiveState{
		agentSession: b2,
		agent:        a,
		platform:     p,
		replyCtx:     "rc-closed",
		stopCh:       make(chan struct{}),
	}
	e.interactiveMu.Lock()
	e.interactiveStates[qxRoute] = st2
	e.interactiveMu.Unlock()
	sendDone := make(chan error, 1)
	sendDone <- nil
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = e.processInteractiveEvents(st2, old2, e.sessions, qxRoute, "m-closed", time.Now(), func() {}, sendDone, "rc-closed", interactiveTurnTracking{})
	}()
	// Synchronous send on unbuffered channel guarantees the event loop has entered select
	// and consumed EventText into textParts before we revoke ownership and close evCh2.
	evCh2 <- Event{Type: EventText, Content: "DETERMINISTIC_PARTIAL"}
	// Second synchronous event ensures EventText handling finished and loop returned to select.
	evCh2 <- Event{Type: EventText, Content: "_PART2"}
	if !e.sessions.DeleteByID(old2.ID) {
		t.Fatalf("DeleteByID(%s) returned false", old2.ID)
	}
	_ = b2.Close()
	<-done

	if hist := old2.GetHistory(0); len(hist) != 0 {
		t.Fatalf("deterministic channelClosed wrote history to deleted session: %+v", hist)
	}
	for _, msg := range p.getSent() {
		if strings.Contains(msg, "DETERMINISTIC_PARTIAL") {
			t.Fatalf("deterministic channelClosed leaked partial reply: %q", msg)
		}
	}
	e.interactiveMu.Lock()
	left := e.interactiveStates[qxRoute]
	e.interactiveMu.Unlock()
	if left != nil {
		t.Fatalf("channelClosed leaked orphan interactiveState after DeleteByID: %+v", left)
	}
}

type qxFailOnDetachModeSession struct {
	*tfSession
	entered chan struct{}
	release chan struct{}
	result  bool
}

func (s *qxFailOnDetachModeSession) SetLiveMode(mode string) bool {
	close(s.entered)
	<-s.release
	return s.result
}

func TestBeginInputModeInFlightFailureChecksDetachAndCancel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		detach  bool
		wantErr error
	}{
		{name: "detached_during_SetLiveMode", detach: true, wantErr: errTurnDetached},
		{name: "canceled_during_SetLiveMode", detach: false, wantErr: errDrainCanceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			b, err := a.StartSession(context.Background(), "")
			if err != nil {
				t.Fatalf("StartSession: %v", err)
			}
			ms := &qxFailOnDetachModeSession{
				tfSession: b.(*tfSession),
				entered:   make(chan struct{}),
				release:   make(chan struct{}),
				result:    false,
			}
			st := &interactiveState{
				agentSession: ms,
				agent:        a,
				platform:     p,
				replyCtx:     "rc-mode-fail",
				stopCh:       make(chan struct{}),
			}
			resultCh := make(chan error, 1)
			go func() {
				_, err := e.beginInputMode(qxRoute, st, ms, "dontAsk", true)
				resultCh <- err
			}()
			<-ms.entered
			if tc.detach {
				st.markStopped()
			} else {
				e.cancel()
			}
			close(ms.release)
			gotErr := <-resultCh
			if !errors.Is(gotErr, tc.wantErr) {
				t.Fatalf("beginInputMode err = %v, want %v", gotErr, tc.wantErr)
			}
			st.mu.Lock()
			active := st.modeOverrideActive
			st.mu.Unlock()
			if active {
				t.Fatalf("modeOverrideActive remained true after abort")
			}
		})
	}
}

type qxBlockingSendSession struct {
	*tfSession
	sendEntered chan struct{}
	sendRelease chan struct{}
	sendErr     error
	sendCount   atomic.Int32
}

func (s *qxBlockingSendSession) Send(prompt, id string, images []ImageAttachment, files []FileAttachment) error {
	s.sendCount.Add(1)
	if s.sendEntered != nil {
		close(s.sendEntered)
	}
	if s.sendRelease != nil {
		<-s.sendRelease
	}
	return s.sendErr
}

type qxMidTurnBlockingSendSession struct {
	*qxBlockingSendSession
}

func (s *qxMidTurnBlockingSendSession) SendMidTurn(prompt, messageID string, images []ImageAttachment, files []FileAttachment) error {
	return nil
}

func TestFirstInputOutboxPostSendInterruptAndPreSendAbort(t *testing.T) {
	t.Run("post_send_interrupt_stays_uncertain_and_silent", func(t *testing.T) {
		e, p, a := qxEnv(t)
		fresh := e.sessions.GetOrCreateActive(qxRoute)
		fresh.SetAgentSessionID("blocking-send", a.Name())
		fresh.PendingFirstInput = &FirstInput{State: "pending", Text: "handoff prompt"}
		e.sessions.Save()

		bs := &qxBlockingSendSession{
			tfSession:   &tfSession{id: "blocking-send", a: a, events: make(chan Event, 4)},
			sendEntered: make(chan struct{}),
			sendRelease: make(chan struct{}),
			sendErr:     errors.New("transport closed"),
		}
		st := &interactiveState{
			agentSession:     bs,
			agent:            a,
			platform:         p,
			replyCtx:         "rc-outbox",
			stopCh:           make(chan struct{}),
			logicalSessionID: fresh.ID,
		}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()

		if !fresh.TryLock() {
			t.Fatal("fresh.TryLock failed")
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.processInteractiveMessageWith(p, &Message{
				SessionKey: qxRoute,
				Platform:   p.Name(),
				MessageID:  "m-outbox",
				Content:    "handoff prompt",
				ReplyCtx:   "rc-outbox",
			}, fresh, a, e.sessions, qxRoute, "", qxRoute)
		}()

		// Wait until blocking as.Send has started executing (backend acceptance is now uncertain).
		<-bs.sendEntered
		e.cancel()
		close(bs.sendRelease)
		<-done

		// Receipt must already be persisted before processInteractiveMessageWith returns and unlocks.
		if fresh.Busy() {
			t.Fatal("session remained locked after turn return")
		}
		if f := fresh.FirstInput(); f == nil || f.State != "uncertain" {
			t.Fatalf("FirstInput immediately after return = %+v, want uncertain", f)
		}
		if bs.sendCount.Load() != 1 {
			t.Fatalf("as.Send call count = %d, want 1", bs.sendCount.Load())
		}
		for _, sent := range p.getSent() {
			if strings.Contains(sent, "transport closed") {
				t.Fatalf("post-send cancel unexpectedly sent error to user: %q", sent)
			}
		}
	})

	t.Run("mid_turn_post_send_interrupt_returns_sentinel_and_preserves_queue", func(t *testing.T) {
		// Direct deterministic check: MidTurnMessageSender branch must convert
		// a post-send shutdown error into errSendInterrupted.
		eDirect, pDirect, aDirect := qxEnv(t)
		bsDirect := &qxMidTurnBlockingSendSession{
			qxBlockingSendSession: &qxBlockingSendSession{
				tfSession:   &tfSession{id: "midturn-direct", a: aDirect, events: make(chan Event, 4)},
				sendEntered: make(chan struct{}),
				sendRelease: make(chan struct{}),
				sendErr:     errors.New("transport closed"),
			},
		}
		stDirect := &interactiveState{
			agentSession: bsDirect,
			agent:        aDirect,
			platform:     pDirect,
			replyCtx:     "rc-midturn-direct",
			stopCh:       make(chan struct{}),
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- eDirect.sendForegroundMessage(stDirect, bsDirect, "hello", "m-mid", nil, nil)
		}()
		<-bsDirect.sendEntered
		eDirect.cancel()
		close(bsDirect.sendRelease)
		if err := <-errCh; !errors.Is(err, errSendInterrupted) {
			t.Fatalf("sendForegroundMessage(MidTurnMessageSender) err = %v, want errSendInterrupted", err)
		}

		// End-to-end check: shutdown during MidTurnMessageSender.Send keeps
		// FirstInput uncertain, stays silent, and does not drop queued messages.
		e, p, a := qxEnv(t)
		fresh := e.sessions.GetOrCreateActive(qxRoute)
		fresh.SetAgentSessionID("midturn-e2e", a.Name())
		fresh.PendingFirstInput = &FirstInput{State: "pending", Text: "handoff prompt"}
		e.sessions.Save()

		bs := &qxMidTurnBlockingSendSession{
			qxBlockingSendSession: &qxBlockingSendSession{
				tfSession:   &tfSession{id: "midturn-e2e", a: a, events: make(chan Event, 4)},
				sendEntered: make(chan struct{}),
				sendRelease: make(chan struct{}),
				sendErr:     errors.New("transport closed"),
			},
		}
		st := &interactiveState{
			agentSession:     bs,
			agent:            a,
			platform:         p,
			replyCtx:         "rc-midturn",
			stopCh:           make(chan struct{}),
			logicalSessionID: fresh.ID,
			pendingMessages: []queuedMessage{
				{platform: p, replyCtx: "rc-q", content: "KEEP_TAIL", messageID: "q1"},
			},
		}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()

		if !fresh.TryLock() {
			t.Fatal("fresh.TryLock failed")
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.processInteractiveMessageWith(p, &Message{
				SessionKey: qxRoute,
				Platform:   p.Name(),
				MessageID:  "m-midturn",
				Content:    "handoff prompt",
				ReplyCtx:   "rc-midturn",
			}, fresh, a, e.sessions, qxRoute, "", qxRoute)
		}()

		<-bs.sendEntered
		e.cancel()
		close(bs.sendRelease)
		<-done

		if f := fresh.FirstInput(); f == nil || f.State != "uncertain" {
			t.Fatalf("FirstInput immediately after return = %+v, want uncertain", f)
		}
		st.mu.Lock()
		queuedLeft := len(st.pendingMessages)
		st.mu.Unlock()
		if queuedLeft != 1 {
			t.Fatalf("pendingMessages len = %d, want 1 preserved", queuedLeft)
		}
		for _, sent := range p.getSent() {
			if strings.Contains(sent, "transport closed") {
				t.Fatalf("mid-turn shutdown cancel unexpectedly sent error: %q", sent)
			}
		}
	})

	t.Run("pre_send_detach_rolls_back_to_pending", func(t *testing.T) {
		e, p, a := qxEnv(t)
		fresh := e.sessions.GetOrCreateActive(qxRoute)
		fresh.SetAgentSessionID("never-send", a.Name())
		fresh.PendingFirstInput = &FirstInput{State: "pending", Text: "goal handoff"}
		e.sessions.Save()

		bs := &qxBlockingSendSession{
			tfSession: &tfSession{id: "never-send", a: a, events: make(chan Event, 4)},
		}
		st := &interactiveState{
			agentSession:     bs,
			agent:            a,
			platform:         p,
			replyCtx:         "rc-outbox-2",
			stopCh:           make(chan struct{}),
			logicalSessionID: fresh.ID,
		}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()

		if !fresh.TryLock() {
			t.Fatal("fresh.TryLock failed")
		}
		// Hold goalControlMu so the send goroutine pauses AFTER SetFirstInputState("in_flight")
		// and BEFORE any backend Send call.
		st.goalControlMu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.processInteractiveMessageWith(p, &Message{
				SessionKey:    qxRoute,
				Platform:      p.Name(),
				MessageID:     "m-outbox-2",
				Content:       "goal handoff",
				ReplyCtx:      "rc-outbox-2",
				goalObjective: true,
			}, fresh, a, e.sessions, qxRoute, "", qxRoute)
		}()

		qxUntil(t, func() bool {
			f := fresh.FirstInput()
			return f != nil && f.State == "in_flight"
		})
		// Detach before Send is invoked, then release goalControlMu.
		st.markStopped()
		st.goalControlMu.Unlock()
		<-done

		// Receipt rollback must be visible immediately once the turn returns and unlocks.
		if fresh.Busy() {
			t.Fatal("session remained locked after pre-send detach")
		}
		if f := fresh.FirstInput(); f == nil || f.State != "pending" {
			t.Fatalf("FirstInput immediately after return = %+v, want pending", f)
		}
		if bs.sendCount.Load() != 0 {
			t.Fatalf("as.Send should not be called after pre-send detach, got %d", bs.sendCount.Load())
		}
		// Remove the stopped state as /stop cleanup does, then confirm an immediate
		// follow-up queue reservation sees "pending" (202), never stale "in_flight" (409).
		e.interactiveMu.Lock()
		delete(e.interactiveStates, qxRoute)
		e.interactiveMu.Unlock()
		_, code, err := e.reserveQueueSession(queueTurnRequest{SessionKey: qxRoute, NewSession: true}, e.sessions, fresh, p, "rc-next", qxRoute, "", queueBindingSnapshot{})
		if err != nil || code != http.StatusAccepted {
			t.Fatalf("immediate reserveQueueSession after pre-send detach = (%d, %v), want 202", code, err)
		}
		fresh.UnlockWithoutUpdate()
	})
}

func TestDrainPendingMessagesStoppedPreservesQueuedMessages(t *testing.T) {
	e, p, a := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	b, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	st := &interactiveState{
		agentSession: b,
		agent:        a,
		platform:     p,
		replyCtx:     "rc-drain",
		stopCh:       make(chan struct{}),
		stopped:      true,
		pendingMessages: []queuedMessage{
			{platform: p, replyCtx: "rc-q1", content: "MUST_NOT_SWALLOW", messageID: "q1"},
		},
	}
	if !s.TryLock() {
		t.Fatalf("TryLock failed")
	}
	released := e.drainPendingMessages(st, s, e.sessions, qxRoute)
	if released {
		t.Fatalf("drainPendingMessages on stopped state returned released=true, want false")
	}
	s.Unlock()
	st.mu.Lock()
	left := len(st.pendingMessages)
	st.mu.Unlock()
	if left != 1 {
		t.Fatalf("stopped drainPendingMessages popped queued message: remaining=%d, want 1", left)
	}
}

func TestDeleteByIDBlocksCommitIDAndEventResult(t *testing.T) {
	e, p, a := qxEnv(t)
	s := e.sessions.GetOrCreateActive(qxRoute)
	s.SetName("CustomName")
	e.sessions.Save()

	evCh := make(chan Event)
	b := &tfSession{id: "late-agent-id", a: a, events: evCh}
	st := &interactiveState{
		agentSession: b,
		agent:        a,
		platform:     p,
		replyCtx:     "rc-del",
		stopCh:       make(chan struct{}),
	}
	e.interactiveMu.Lock()
	e.interactiveStates[qxRoute] = st
	e.interactiveMu.Unlock()

	sendDone := make(chan error, 1)
	sendDone <- nil
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = e.processInteractiveEvents(st, s, e.sessions, qxRoute, "m-del", time.Now(), func() {}, sendDone, "rc-del", interactiveTurnTracking{})
	}()

	evCh <- Event{Type: EventThinking, Content: "armed"}
	if !e.sessions.DeleteByID(s.ID) {
		t.Fatalf("DeleteByID(%s) returned false", s.ID)
	}
	evCh <- Event{Type: EventResult, SessionID: "late-agent-id", Content: "DELETED_REPLY", Done: true}
	<-done

	if got := e.sessions.GetSessionName("late-agent-id"); got != "" {
		t.Fatalf("commitID persisted orphan session name after DeleteByID: %q", got)
	}
	if hist := s.GetHistory(0); len(hist) != 0 {
		t.Fatalf("EventResult wrote history to deleted session: %+v", hist)
	}
	for _, msg := range p.getSent() {
		if strings.Contains(msg, "DELETED_REPLY") {
			t.Fatalf("EventResult sent reply for deleted session: %q", msg)
		}
	}
	e.interactiveMu.Lock()
	left := e.interactiveStates[qxRoute]
	e.interactiveMu.Unlock()
	if left != nil {
		t.Fatalf("DeleteByID orphan interactiveState not cleaned up: %+v", left)
	}
}

type qxGated230002Platform struct {
	*tqPlatform
	mu        sync.Mutex
	gateOn    bool
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	sendErr   error
}

func (p *qxGated230002Platform) Send(ctx context.Context, replyCtx any, content string) error {
	p.mu.Lock()
	gated := p.gateOn && strings.Contains(content, "run hot visible")
	err := p.sendErr
	p.mu.Unlock()
	if gated {
		p.enterOnce.Do(func() { close(p.entered) })
		<-p.release
		return err
	}
	return p.tqPlatform.Send(ctx, replyCtx, content)
}

func TestQueueExecutorFastFail230002HotDoesNotBlockReporting(t *testing.T) {
	feishuErr := errors.New("feishu send failed: code=230002 msg=Bot/User can NOT be out of the chat")

	for _, kind := range []string{"pending_rotation", "queued_turn"} {
		t.Run(kind, func(t *testing.T) {
			base := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
			gp := &qxGated230002Platform{
				tqPlatform: base,
				entered:    make(chan struct{}),
				release:    make(chan struct{}),
				sendErr:    feishuErr,
			}

			blockStart := make(chan struct{})
			startGateActive := false
			var startMu sync.Mutex
			tfA := &tfAgent{started: make(chan tfStart, 16)}
			a := &controllableAgent{
				startSessionFn: func(ctx context.Context, sessionID string) (AgentSession, error) {
					startMu.Lock()
					gated := startGateActive
					startMu.Unlock()
					if gated {
						select {
						case <-blockStart:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return tfA.StartSession(ctx, sessionID)
				},
			}

			e := NewEngine("test", a, []Platform{gp}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
			e.dataDir = t.TempDir()
			t.Cleanup(func() {
				startMu.Lock()
				if startGateActive {
					startGateActive = false
					close(blockStart)
				}
				startMu.Unlock()
				_ = e.Stop()
			})

			// Warm up a hot live backend on qxRoute.
			e.ReceiveMessage(gp, &Message{Platform: "test", SessionKey: qxRoute, MessageID: "WARM", Content: "WARM", UserID: "u", ReplyCtx: tfContext{"chat", "", "root"}})
			tfNext(t, tfA, "WARM").s.finish("WARM-OK")
			qxIdle(t, e, qxRoute)
			active := e.sessions.GetOrCreateActive(qxRoute)

			gp.mu.Lock()
			gp.gateOn = true
			gp.mu.Unlock()

			api := &APIServer{engines: map[string]*Engine{"test": e}}
			reports := make(chan queueTurnReport, 4)
			x := newQueueExecutor(api, context.Background(), func(_ context.Context, _, event string, body queueTurnReport) error {
				if event == "finished" {
					reports <- body
				}
				return nil
			})
			x.halt = func(string) (bool, error) { return false, nil }

			_, code, err := x.accept(queueTurnRequest{
				ItemID: "q_230002_hot_" + kind, Attempt: "a1", Project: "test",
				SessionKey: qxRoute, Prompt: "run hot visible", Visible: true,
			})
			if err != nil || code != http.StatusAccepted {
				t.Fatalf("accept: HTTP %d err=%v", code, err)
			}

			select {
			case <-gp.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("visible prompt send not entered")
			}

			if kind == "pending_rotation" {
				startMu.Lock()
				startGateActive = true
				startMu.Unlock()
				op, rotErr := e.ScheduleRotation(RotateRequest{
					Project:           "test",
					SessionKey:        qxRoute,
					ExpectedSessionID: active.ID,
					RequestID:         "rot-hot-230002",
					Handoff:           "handoff while 230002 in flight",
				})
				if rotErr != nil || op.Status != "SCHEDULED" {
					t.Fatalf("ScheduleRotation: state=%q err=%v", op.Status, rotErr)
				}
			} else {
				qxFireTimer(t, e, qxRoute)
				qxUntil(t, func() bool {
					st := qxPrimary(e)
					if st == nil {
						return false
					}
					st.mu.Lock()
					defer st.mu.Unlock()
					return len(st.pendingMessages) == 1
				})
			}

			// Release platform.Send so it returns 230002 while rotation/queued work is blocked.
			close(gp.release)

			select {
			case rep := <-reports:
				if rep.Status != queueReportFailed || rep.Reason != queueReasonBotNotInChat {
					t.Fatalf("unexpected report: %+v", rep)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("230002 fast-fail report blocked by hot %s", kind)
			}

			gp.mu.Lock()
			gp.gateOn = false
			gp.mu.Unlock()

			if kind == "pending_rotation" {
				startMu.Lock()
				startGateActive = false
				close(blockStart)
				startMu.Unlock()
				tfNext(t, tfA, "handoff while 230002 in flight").s.finish("ROT-OK")
				qxUntil(t, func() bool {
					cur := e.sessions.LookupActive(qxRoute)
					return cur != nil && cur.ID != active.ID && !cur.Busy() && !active.Busy()
				})
			} else {
				// Queued timer now runs asynchronously on the hot backend; unblock and verify clean release.
				tfNext(t, tfA, "FIRST").s.finish("TIMER-OK")
				qxUntil(t, func() bool { return !active.Busy() })
			}
		})
	}
}

// A hot drain recovering an empty rotation reservation must stay in recovery
// even if a concurrent /goal clear empties the queue after the async drain
// passed its ownership check. The pending rotation must complete instead of
// being marked FAILED and later arrivals must not be dropped as ended.
func TestFinishHotDrainConcurrentGoalClearRecovery(t *testing.T) {
	t.Run("with_pending_rotation", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s := e.sessions.GetOrCreateActive(qxRoute)
		if !s.TryLock() {
			t.Fatal("busy")
		}
		goal := &qxQueuedGoalBackend{goalTestSession: &goalTestSession{queuingAgentSession: newQueuingSession("main")}}
		e.agent = &qxGoalAgent{tfAgent: a, primary: goal}
		st := &interactiveState{
			platform:         p,
			replyCtx:         tfContext{"chat", "", "root"},
			rotationRecovery: true,
			logicalSessionID: s.ID,
			agent:            e.agent,
			rotationRouteKey: qxRoute,
			eventsNeedResync: true,
		}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()
		tfSend(e, p.tfPlatform, "", "/goal OLD")
		st.mu.Lock()
		queued := len(st.pendingMessages)
		st.mu.Unlock()
		if queued != 1 {
			t.Fatalf("goal not queued: %d", queued)
		}
		op, err := e.ScheduleRotation(RotateRequest{
			Project:           "test",
			SessionKey:        qxRoute,
			ExpectedSessionID: s.ID,
			RequestID:         "hot-drain-goal-clear",
			Handoff:           "HANDOFF-NEXT",
		})
		if err != nil || op.Status != "SCHEDULED" {
			t.Fatalf("ScheduleRotation: status=%q err=%v", op.Status, err)
		}

		// Hold rotationMu so the async drain stops after its first ownership
		// check. /goal clear empties the queue before finishHotDrain inspects
		// state, the exact window where recovery used to look like a dead turn.
		e.rotationMu.Lock()
		go e.drainOrphanedQueueMode(s, e.sessions, qxRoute, e.agent, "", true)
		qxWaitCallers(t, "drainOrphanedQueueMode", 1)
		tfSend(e, p.tfPlatform, "", "/goal clear")
		st.mu.Lock()
		remaining := len(st.pendingMessages)
		st.mu.Unlock()
		if remaining != 0 {
			e.rotationMu.Unlock()
			t.Fatalf("goal clear left %d queued messages", remaining)
		}
		if !tfSaw(p.tfPlatform, e.i18n.Tf(MsgDeferredQueueCleared, 1)) {
			e.rotationMu.Unlock()
			t.Fatalf("clear reply missing: %q", p.getSent())
		}
		e.rotationMu.Unlock()

		qxUntil(t, func() bool {
			op, err := e.sessions.Rotation("hot-drain-goal-clear")
			return err == nil && op.Status != "SCHEDULED"
		})
		final, err := e.sessions.Rotation("hot-drain-goal-clear")
		if err != nil {
			t.Fatalf("rotation receipt: %v", err)
		}
		if final.Status != "SWITCHED" {
			t.Fatalf("rotation status=%q err=%q, want SWITCHED", final.Status, final.Error)
		}
		if _, pending := e.sessions.PendingRotation(qxRoute, s.ID); pending {
			t.Fatal("rotation still pending after recovery drain")
		}
		if tfSaw(p.tfPlatform, "agent session ended") {
			t.Fatalf("recovery turn dropped with agent session ended: %q", p.getSent())
		}

		handoff := tfNext(t, a, "HANDOFF-NEXT")
		tfSend(e, p.tfPlatform, "", "AFTER-CLEAR")
		handoff.s.finish("HANDOFF-DONE")
		tfNext(t, a, "AFTER-CLEAR").s.finish("AFTER-DONE")
		qxUntil(t, func() bool {
			cur := e.sessions.LookupActive(qxRoute)
			return cur != nil && cur.ID != s.ID && !cur.Busy() && !s.Busy()
		})
		if tfSaw(p.tfPlatform, "agent session ended") {
			t.Fatalf("later message dropped with agent session ended: %q", p.getSent())
		}
	})

	t.Run("no_pending_rotation_empty_shell_cleanup", func(t *testing.T) {
		e, p, a := qxEnv(t)
		s := e.sessions.GetOrCreateActive(qxRoute)
		if !s.TryLock() {
			t.Fatal("busy")
		}
		goal := &qxQueuedGoalBackend{goalTestSession: &goalTestSession{queuingAgentSession: newQueuingSession("main")}}
		e.agent = &qxGoalAgent{tfAgent: a, primary: goal}
		st := &interactiveState{
			platform:         p,
			replyCtx:         tfContext{"chat", "", "root"},
			rotationRecovery: true,
			logicalSessionID: s.ID,
			agent:            e.agent,
			rotationRouteKey: qxRoute,
			eventsNeedResync: true,
		}
		e.interactiveMu.Lock()
		e.interactiveStates[qxRoute] = st
		e.interactiveMu.Unlock()
		tfSend(e, p.tfPlatform, "", "/goal OLD")
		st.mu.Lock()
		queued := len(st.pendingMessages)
		st.mu.Unlock()
		if queued != 1 {
			t.Fatalf("goal not queued: %d", queued)
		}

		// No PendingRotation: /goal clear empties the queue in the window
		// before finishHotDrain inspects state. The recovery shell has no
		// backend, queue or rotation, so releaseRotationReservation must
		// fence and delete it instead of leaving a permanent 409 stub.
		e.rotationMu.Lock()
		go e.drainOrphanedQueueMode(s, e.sessions, qxRoute, e.agent, "", true)
		qxWaitCallers(t, "drainOrphanedQueueMode", 1)
		tfSend(e, p.tfPlatform, "", "/goal clear")
		st.mu.Lock()
		remaining := len(st.pendingMessages)
		st.mu.Unlock()
		if remaining != 0 {
			e.rotationMu.Unlock()
			t.Fatalf("goal clear left %d queued messages", remaining)
		}
		e.rotationMu.Unlock()

		qxUntil(t, func() bool { return !s.Busy() && qxPrimary(e) == nil })
		st.mu.Lock()
		stopped := st.stopped
		st.mu.Unlock()
		if !stopped {
			t.Fatal("empty rotationRecovery shell was deleted without a stop fence")
		}
		if len(a.started) != 0 {
			t.Fatal("empty recovery shell started a backend")
		}

		if !e.sessions.DeleteByID(s.ID) {
			t.Fatal("DeleteByID failed")
		}
		s2 := e.sessions.GetOrCreateActive(qxRoute)
		e.agent = a
		x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, t.Context(), func(context.Context, string, string, queueTurnReport) error { return nil })
		if _, code, err := x.accept(queueTurnRequest{ItemID: "q_s2", Project: "test", SessionKey: qxRoute, Prompt: "S2-AFTER", NewSession: true}); err != nil || code != http.StatusAccepted {
			t.Fatalf("s2 accept after empty shell cleanup: code=%d err=%v (409 regression)", code, err)
		}
		tfNext(t, a, "S2-AFTER").s.finish("S2-DONE")
		qxWaitReported(t, x)
		qxUntil(t, func() bool { return !s2.Busy() })
	})
}

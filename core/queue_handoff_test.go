package core

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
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

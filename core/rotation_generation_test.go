package core

import (
	"context"
	"errors"

	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type auditPlatform struct {
	stubPlatformEngine
	gate    chan struct{}
	arrived chan struct{}
}

func (p *auditPlatform) Send(ctx context.Context, rc any, text string) error {
	if strings.Contains(text, "old B failed") {
		close(p.arrived)
		<-p.gate
	}
	return p.stubPlatformEngine.Send(ctx, rc, text)
}
func TestR7AuditGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, s, session, w, _ := wireEngine(t)
		a := &rotationWire{stoppedWire: w}
		s.agentSession = a
		s.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
		p := &auditPlatform{gate: make(chan struct{}), arrived: make(chan struct{})}
		p.n = "test"
		s.platform = p
		session.SetAgentSessionID(a.CurrentSessionID(), e.agent.Name())
		a.completed = 1
		a.events <- Event{Type: EventError, Done: true, Error: errors.New("old B failed")}
		e.startUnsolicitedReader(s, session, e.sessions, wireKey, "")
		synctest.Wait()
		select {
		case <-p.arrived:
		default:
			t.Fatal("error send not reached")
		}
		close(w.done)
		close(w.events)
		if !session.TryLock() {
			t.Fatal("lock")
		}
		defer session.Unlock()
		ag := &preparingAgent{prepare: func() (AgentSession, error) { return newControllableSession("replacement"), nil }}
		next, err := e.startInteractiveStateWith(wireKey, p, "Q", session, e.sessions, ag, wireKey, interactiveStartOptions{})
		if err != nil || next == nil || s == next {
			t.Fatalf("no replacement %v", err)
		}
		op, err := e.ScheduleRotation(RotateRequest{SessionKey: wireKey, ExpectedSessionID: session.ID, RequestID: "R2", Handoff: "fresh"})
		if err != nil || op.Status != "SCHEDULED" {
			t.Fatalf("cannot schedule R2 %v %s", err, op.Status)
		}
		close(p.gate)
		synctest.Wait()
		after, _ := e.sessions.Rotation("R2")
		if after.Status != "SCHEDULED" {
			t.Errorf("old reader changed new R2: %s -> %s, %s", op.Status, after.Status, after.Error)
		}
	})
}
func TestR7AuditDuplicateFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, s, session, w, p := wireEngine(t)
		a := &countWire{rotationWire: &rotationWire{stoppedWire: w}}
		session.SetAgentSessionID(a.CurrentSessionID(), e.agent.Name())
		s.agentSession = a
		s.topicWork = &topicWorkWatcher{as: a, wake: make(chan struct{}, 1)}
		alerts := 0
		e.rotationAlert = func(key, msg string) { alerts++ }
		s.agent = &preparingAgent{prepare: func() (AgentSession, error) {
			a.completed = 1
			a.events <- Event{Type: EventError, Done: true, Error: errors.New("B failed")}
			synctest.Wait()
			return nil, errors.New("candidate failed")
		}}
		e.startUnsolicitedReader(s, session, e.sessions, wireKey, "")
		synctest.Wait()
		op, err := e.ScheduleRotation(RotateRequest{SessionKey: wireKey, ExpectedSessionID: session.ID, RequestID: "R", Handoff: "next"})
		synctest.Wait()
		if err == nil || op.Status != "FAILED" || alerts != 1 {
			t.Errorf("op=%s alerts=%d sent=%q", op.Status, alerts, p.getSent())
		}
	})
}
func TestR7AuditBridge(t *testing.T) {
	e, s, _, w, p := wireEngine(t)
	got := make(chan *Message, 1)
	bp := &BridgePlatform{handler: func(_ Platform, m *Message) { got <- m }}
	ba := &bridgeAdapter{platform: "test", server: &BridgeServer{engines: map[string]*bridgeEngineRef{"test": {engine: e, platform: bp}}}}
	s.pending = &pendingPermission{backend: w, responding: true, Resolved: make(chan struct{})}
	ba.handleCardAction([]byte(`{"action":"askq:0:1","session_key":"test:chat:user","project":"test"}`))
	select {
	case msg := <-got:
		if !e.handlePendingPermission(p, msg, msg.Content, wireKey) {
			t.Errorf("duplicate falls through as ordinary input %q flag=%v", msg.Content, msg.IsPermissionResponse)
		}
	case <-time.After(time.Second):
		t.Fatal("bridge timeout")
	}
}

func TestPermissionCallbackRouteIsolation(t *testing.T) {
	e, _, _, w, p := wireEngine(t)
	keys := []string{wireKey, wireKey + "#queue:s2", wireKey + "#timer:s3", "/tmp/work:" + wireKey + "#cron:s4"}
	var entries []*pendingPermission
	for _, key := range keys {
		pp := &pendingPermission{nonce: permissionNonce(), backend: w, platform: p.Name(), route: wireKey, Resolved: make(chan struct{})}
		e.interactiveStates[key] = &interactiveState{agentSession: w, pending: pp}
		entries = append(entries, pp)
	}
	for i := len(keys) - 1; i >= 0; i-- {
		click := "perm:allow_all:" + entries[i].nonce
		for _, route := range []string{"test:different:user", wireKey} {
			m := &Message{SessionKey: route, Platform: "test", Content: click, IsPermissionResponse: true}
			if !e.handlePendingPermission(p, m, click, route) {
				t.Fatal("click fell through to text")
			}
			s := e.interactiveStates[keys[i]]
			if s.approveAll != (route == wireKey) || (s.pending == nil) != (route == wireKey) {
				t.Fatalf("wrong route %s -> %s", route, keys[i])
			}
		}
		for j := 0; j < i; j++ {
			if e.interactiveStates[keys[j]].pending != entries[j] {
				t.Fatal("consumed another pending request")
			}
		}
	}
}

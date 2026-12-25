package core

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const relayKey = "test:chat:user"

func relayEngine(t *testing.T, path string) (*Engine, *rotAgent, *rotColdPlatform) {
	t.Helper()
	a := &rotAgent{}
	p := &rotColdPlatform{rotPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}}
	e := NewEngine("rotation", a, []Platform{p}, path, LangEnglish)
	e.streamPreview.Enabled = false
	t.Cleanup(e.cancel)
	e.sessions.GetOrCreateActive(relayKey)
	return e, a, p
}

func lazyRequest(old *Session) RotateRequest {
	return RotateRequest{SessionKey: relayKey, ExpectedSessionID: old.ID, RequestID: "lazy", Handoff: "PRIVATE_PREFIX", Lazy: true}
}

func TestSessionRotation_LazyIdleAndNextInputPrefix(t *testing.T) {
	e, a, p := relayEngine(t, "")
	e.SetHandoffWorkingDelayForTest(10 * time.Millisecond)
	op, err := e.ScheduleRotation(lazyRequest(e.sessions.LookupActive(relayKey)))
	if err != nil || op.Status != "SWITCHED" || !op.Lazy {
		t.Fatal(op, err)
	}
	fresh := e.sessions.LookupActive(relayKey)
	f := fresh.FirstInput()
	if f == nil || !f.Lazy || f.AutoHandoff || f.State != "pending" || fresh.Busy() || a.count() != 0 || !rotSentContains(&p.rotPlatform, e.i18n.Tf(MsgRotationSwitchedLazy, fresh.ID)) {
		t.Fatal("invalid lazy state", f)
	}
	if _, used := e.queuedPrompt(fresh, queuedMessage{goalObjective: true}); used {
		t.Fatal("goal consumed handoff")
	}
	if prompt, used := e.queuedPrompt(fresh, queuedMessage{content: "queued"}); !used || prompt != "PRIVATE_PREFIX\n\nqueued" {
		t.Fatal(prompt)
	}
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: relayKey, Content: "input", ReplyCtx: "chat"})
	rotWait(t, func() bool {
		return a.at(0) != nil && len(a.at(0).sent()) == 1 && fresh.FirstInput().State == "accepted"
	})
	if got := a.at(0).sent()[0]; got != "PRIVATE_PREFIX\n\ninput" {
		t.Fatal(got)
	}
	if h := fresh.GetHistory(1); len(h) != 1 || h[0].Content != "input" {
		t.Fatal(h)
	}
	time.Sleep(40 * time.Millisecond)
	if rotSentContains(&p.rotPlatform, "still processing") {
		t.Fatal("lazy input launched watchdog")
	}
	a.at(0).events <- Event{Type: EventResult, Done: true, Content: "done"}
	rotWait(t, func() bool { return !fresh.Busy() })
}

func TestSessionRotation_LazyScheduledDrainsMigratedFIFO(t *testing.T) {
	e, a, p, old := rotStart(t)
	op, err := e.ScheduleRotation(lazyRequest(old))
	if err != nil || op.Status != "SCHEDULED" {
		t.Fatal(op, err)
	}
	for _, text := range []string{"first", "second"} {
		e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: relayKey, Content: text, ReplyCtx: "chat"})
	}
	a.at(0).events <- Event{Type: EventResult, Done: true, Content: "A_DONE"}
	rotWait(t, func() bool {
		return a.at(1) != nil && len(a.at(1).sent()) >= 2 && !e.sessions.LookupActive(relayKey).Busy()
	})
	if got := a.at(1).sent(); len(got) != 2 || got[0] != "PRIVATE_PREFIX\n\nfirst" || got[1] != "second" || rotSentContains(p, "another rotation is finalizing") {
		t.Fatal(got)
	}
}

func TestSessionRotation_LazyIdempotencySupersedeAndFingerprint(t *testing.T) {
	e, a, _, old := rotStart(t)
	req := lazyRequest(old)
	if _, err := e.sessions.PrepareRotation(relayKey, old.ID, "prior", "", "old"); err != nil {
		t.Fatal(err)
	}
	e.interactiveMu.Lock()
	state := e.interactiveStates[relayKey]
	e.interactiveMu.Unlock()
	cancel := make(chan struct{})
	state.mu.Lock()
	state.autoRotateCancelCh = cancel
	state.mu.Unlock()
	op, err := e.ScheduleRotation(req)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancel:
	default:
		t.Fatal("auto still active")
	}
	if prior, _ := e.sessions.Rotation("prior"); prior.Status != "SUPERSEDED" {
		t.Fatal(prior)
	}
	req.Lazy = false
	if _, err = e.ScheduleRotation(req); !errors.Is(err, ErrRotationStale) {
		t.Fatal(err)
	}
	if _, err = e.sessions.PrepareRotationWithLazy(relayKey, old.ID, req.RequestID, "", req.Handoff, false); !errors.Is(err, ErrRotationStale) {
		t.Fatal(err)
	}
	ops := map[string]*RotationOperation{op.RequestID: &op}
	fp := rotationsFingerprint(ops)
	op.Lazy = false
	if fp == rotationsFingerprint(ops) {
		t.Fatal("lazy missing in fingerprint")
	}
	a.at(0).events <- Event{Type: EventResult, Done: true, Content: "done"}
	rotWait(t, func() bool {
		return e.sessions.LookupActive(relayKey) != old && !e.sessions.LookupActive(relayKey).Busy()
	})

	path := filepath.Join(t.TempDir(), "sessions.json")
	before, _, _ := relayEngine(t, path)
	if _, err := before.ScheduleRotation(lazyRequest(before.sessions.LookupActive(relayKey))); err != nil {
		t.Fatal(err)
	}
	sm := before.sessions
	fresh := sm.LookupActive(relayKey)
	if err = sm.SetFirstInputState(fresh, "in_flight"); err != nil {
		t.Fatal(err)
	}
	if err = sm.finishFirstInput(fresh, context.Canceled); err != context.Canceled || fresh.FirstInput().State != "pending" {
		t.Fatal("lost retry", err)
	}
	if err = sm.SetFirstInputState(fresh, "in_flight"); err != nil {
		t.Fatal(err)
	}
	before.cancel()
	after, backend, p := relayEngine(t, path)
	restored := after.sessions.LookupActive(relayKey)
	if restored.ID != fresh.ID || restored.FirstInput().State != "in_flight" || !restored.FirstInput().Lazy {
		t.Fatal("lost persisted handoff")
	}
	after.ReceiveMessage(p, &Message{Platform: "test", SessionKey: relayKey, Content: "retry", ReplyCtx: "chat"})
	rotWait(t, func() bool { return backend.at(0) != nil && len(backend.at(0).sent()) > 0 })
	if got := backend.at(0).sent()[0]; got != "PRIVATE_PREFIX\n\nretry" {
		t.Fatal(got)
	}
	backend.at(0).events <- Event{Type: EventResult, Done: true, Content: "done"}
	rotWait(t, func() bool { return !restored.Busy() })
}

type relayWatchPlatform struct {
	rotColdPlatform
	block, entered, cancelled chan struct{}
}

func (p *relayWatchPlatform) Send(ctx context.Context, rc any, content string) error {
	if p.block != nil && strings.Contains(content, "still processing") {
		close(p.entered)
		<-ctx.Done()
		close(p.cancelled)
		<-p.block
	}
	return p.rotPlatform.Send(ctx, rc, content)
}

func watchRelay(t *testing.T, block bool) (*Engine, *relayWatchPlatform, *rotAgentSession, *Session) {
	t.Helper()
	p := &relayWatchPlatform{}
	p.n = "test"
	if block {
		p.block = make(chan struct{})
		p.entered = make(chan struct{})
		p.cancelled = make(chan struct{})
	}
	a := &rotAgent{}
	e := NewEngine("rotation", a, []Platform{p}, "", LangEnglish)
	t.Cleanup(e.cancel)
	e.streamPreview.Enabled = false
	if e.handoffWorkingDelay() != 45*time.Second {
		t.Fatal("wrong default")
	}
	e.SetHandoffWorkingDelayForTest(50 * time.Millisecond)
	req := lazyRequest(e.sessions.GetOrCreateActive(relayKey))
	req.Lazy = false
	if _, err := e.ScheduleRotation(req); err != nil {
		t.Fatal(err)
	}
	rotWait(t, func() bool { return len(a.at(0).sent()) == 1 })
	return e, p, a.at(0), e.sessions.LookupActive(relayKey)
}

func TestRotationHandoffWorkingNotice_FiresOnSlowFirstOutput(t *testing.T) {
	_, p, as, s := watchRelay(t, false)
	as.events <- Event{Type: EventText, Content: "buffered only"}
	time.Sleep(120 * time.Millisecond)
	rotWait(t, func() bool { return rotSentContains(&p.rotPlatform, "still processing") })
	as.events <- Event{Type: EventResult, Done: true, Content: "body"}
	rotWait(t, func() bool { return !s.Busy() })
	got := strings.Join(p.getSent(), "|")
	if strings.Count(got, "still processing") != 1 || !strings.Contains(got, "body") {
		t.Fatal(got)
	}
}

func TestRotationHandoffWorkingNotice_SuppressedOnFastOutput(t *testing.T) {
	_, p, as, s := watchRelay(t, false)
	as.events <- Event{Type: EventGoal, Content: "visible"}
	rotWait(t, func() bool { return rotSentContains(&p.rotPlatform, "visible") })
	time.Sleep(120 * time.Millisecond)
	as.events <- Event{Type: EventResult, Done: true, Content: "body"}
	rotWait(t, func() bool { return !s.Busy() })
	if rotSentContains(&p.rotPlatform, "still processing") {
		t.Fatal(p.getSent())
	}
}

func TestRotationHandoffWorkingNotice_QueuedTurn2NoLeakAndPostReplyOrder(t *testing.T) {
	e, p, as, s := watchRelay(t, false)
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: relayKey, Content: "next", ReplyCtx: "other"})
	as.events <- Event{Type: EventResult, Done: true, Content: "NO_REPLY"}
	rotWait(t, func() bool { return len(as.sent()) == 2 })
	time.Sleep(120 * time.Millisecond)
	as.events <- Event{Type: EventResult, Done: true, Content: "second"}
	rotWait(t, func() bool { return !s.Busy() })
	if rotSentContains(&p.rotPlatform, "still processing") {
		t.Fatal(p.getSent())
	}

	_, p, as, s = watchRelay(t, true)
	select {
	case <-p.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("notice not started")
	}
	as.events <- Event{Type: EventResult, Done: true, Content: "final-body"}
	select {
	case <-p.cancelled:
	case <-time.After(3 * time.Second):
		close(p.block)
		t.Fatal("notice not cancelled")
	}
	time.Sleep(20 * time.Millisecond)
	early := rotSentContains(&p.rotPlatform, "final-body")
	close(p.block)
	rotWait(t, func() bool { return !s.Busy() })
	got := strings.Join(p.getSent(), "|")
	if early || strings.Index(got, "still processing") < 0 || strings.Index(got, "final-body") < strings.Index(got, "still processing") {
		t.Fatal(got)
	}
}

func TestRotationHandoffWorkingNotice_ChannelClosedStopsWatchdog(t *testing.T) {
	// Case 1: channelClosed races with an in-flight watchdog Send; watchdog must be
	// cancelled and awaited synchronously BEFORE partial assistant text is emitted.
	_, p, as, s := watchRelay(t, true)
	as.events <- Event{Type: EventText, Content: "partial-body"}
	select {
	case <-p.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("notice not started")
	}
	close(as.events)
	select {
	case <-p.cancelled:
	case <-time.After(3 * time.Second):
		close(p.block)
		t.Fatal("channelClosed did not cancel watchdog before emitting partial output")
	}
	time.Sleep(20 * time.Millisecond)
	early := rotSentContains(&p.rotPlatform, "partial-body")
	close(p.block)
	rotWait(t, func() bool { return !s.Busy() })
	got := strings.Join(p.getSent(), "|")
	if early || strings.Count(got, "still processing") != 1 || strings.Index(got, "partial-body") < strings.Index(got, "still processing") {
		t.Fatalf("unexpected send order on channelClosed: early=%v sent=%q", early, got)
	}

	// Case 2: channelClosed before watchdog delay elapses suppresses any late notice.
	_, p, as, s = watchRelay(t, false)
	as.events <- Event{Type: EventText, Content: "early-partial"}
	close(as.events)
	rotWait(t, func() bool { return !s.Busy() })
	time.Sleep(120 * time.Millisecond)
	if rotSentContains(&p.rotPlatform, "still processing") || !rotSentContains(&p.rotPlatform, "early-partial") {
		t.Fatalf("late watchdog notice leaked after channelClosed: %v", p.getSent())
	}
}

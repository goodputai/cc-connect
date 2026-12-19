package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const pushKey = "test:chat:commander"

type pushAgent struct {
	tfAgent
	closing, release    chan struct{}
	fail                string
	resumes             chan string
	inputs              chan string
	startCheck          func(string) error
	beforeSend          func(string, string)
	permission          func()
	holdID              atomic.Bool
	readingID, resumeID chan struct{}
}

type pushSession struct {
	*tfSession
	owner *pushAgent
}

func (s *pushSession) CurrentSessionID() string {
	if s.owner.holdID.CompareAndSwap(true, false) {
		close(s.owner.readingID)
		<-s.owner.resumeID
	}
	return s.id
}

func (s *pushSession) Close() error {
	if s.id == "2" && s.owner.fail == "second-close" {
		return errors.New("second close failed")
	}
	if s.id == "1" {
		close(s.owner.closing)
		<-s.owner.release
		if s.owner.fail == "close" {
			return errors.New("close failed")
		}
	}
	return s.tfSession.Close()
}
func (s *pushSession) Send(text, id string, imgs []ImageAttachment, files []FileAttachment) error {
	if s.owner.beforeSend != nil {
		s.owner.beforeSend(text, id)
	}
	detail := id
	for _, f := range files {
		detail += "/" + f.FileName + "/" + string(f.Data)
	}
	s.owner.inputs <- detail
	return s.tfSession.Send(text, id, imgs, files)
}
func (a *pushAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	a.resumes <- id
	if a.startCheck != nil {
		if err := a.startCheck(id); err != nil {
			return nil, err
		}
	}
	if a.fail == "resume" && id != "" {
		return nil, errors.New("cannot resume")
	}
	s, err := a.tfAgent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	if a.fail == "dead" && s.(*tfSession).id == "2" {
		_ = s.Close()
	}
	return &pushSession{s.(*tfSession), a}, nil
}

func (a *pushAgent) SetMode(string)  {}
func (a *pushAgent) GetMode() string { return "default" }
func (a *pushAgent) PermissionModes() []PermissionModeInfo {
	return []PermissionModeInfo{{Key: "default", Name: "Default"}}
}
func (s *pushSession) RespondPermission(string, PermissionResult) error {
	if s.owner.permission != nil {
		s.owner.permission()
	}
	return nil
}

type pushPlatform struct {
	beforeReply func(any, string)
	beforeSend  func(any, string)
	stubPlatformEngine
	typing, release chan struct{}
}

func (p *pushPlatform) Reply(ctx context.Context, rc any, content string) error {
	if p.beforeReply != nil {
		p.beforeReply(rc, content)
	}
	return p.stubPlatformEngine.Reply(ctx, rc, content)
}

func (p *pushPlatform) StartTyping(_ context.Context, rc any) func() {
	if rc == "B" && p.typing != nil {
		close(p.typing)
		<-p.release
	}
	return func() {}
}
func (p *pushPlatform) Send(ctx context.Context, rc any, content string) error {
	if p.beforeSend != nil {
		p.beforeSend(rc, content)
	}
	return p.stubPlatformEngine.Send(ctx, rc, rc.(string)+":"+content)
}
func pushEnv(t *testing.T, fail string) (*Engine, *pushPlatform, *pushAgent, func(string), func()) {
	t.Helper()
	p := &pushPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}
	a := &pushAgent{tfAgent: tfAgent{started: make(chan tfStart, 12)}, closing: make(chan struct{}), release: make(chan struct{}), fail: fail, resumes: make(chan string, 12), inputs: make(chan string, 12)}
	e := NewEngine("push", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	unblock := sync.OnceFunc(func() { close(a.release) })
	t.Cleanup(func() { unblock(); _ = e.Stop() })
	send := func(text string) {
		m := &Message{Platform: "test", SessionKey: pushKey, MessageID: text, UserID: "commander", Content: text, ReplyCtx: text}
		if text == "B" {
			m.Files = []FileAttachment{{FileName: "notes.txt", Data: []byte("body")}}
		}
		e.ReceiveMessage(p, m)
	}
	return e, p, a, send, unblock
}
func pushAwait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(4 * time.Second):
		t.Fatal("handoff did not reach barrier")
	}
}
func TestPushHandoff(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	send("A")
	first := tfNext(t, &a.tfAgent, "A")
	orig := e.sessions.LookupActive(pushKey)
	if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: orig.ID, RequestID: "before", Handoff: "other"}); err != nil {
		t.Fatal(err)
	}
	send("B")
	send("C")
	send("/push")
	pushAwait(t, a.closing)
	if op, err := e.sessions.Rotation("before"); err != nil || op.Status != "CANCELLED" {
		t.Fatal("prior rotation survived")
	}
	if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: orig.ID, RequestID: "during", Handoff: "other"}); !errors.Is(err, ErrRotationStale) {
		t.Fatalf("late switch was not rejected: %v", err)
	}
	send("/push")
	send("D")
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: pushKey, Recalled: true, MessageID: "C"})
	if a.count.Load() != 1 {
		t.Fatal("started a second process before close completed")
	}
	release()
	next := tfNext(t, &a.tfAgent, "B")
	if first.s.Alive() || next.s == first.s || e.sessions.LookupActive(pushKey) != orig || <-a.resumes != "" || <-a.resumes != first.s.id {
		t.Fatal("wrong handoff")
	}
	if <-a.inputs != "A" || <-a.inputs != "B/notes.txt/body" {
		t.Fatal("queued attachment or message ID lost")
	}
	next.s.finish("done-b")
	last := tfNext(t, &a.tfAgent, "D")
	if last.s != next.s || <-a.inputs != "D" {
		t.Fatal("late push crossed into another turn")
	}
	last.s.finish("done-d")
	qxIdle(t, e, pushKey)
	got := strings.Join(p.getSent(), "\n")
	if !strings.Contains(got, "B:done-b") || !strings.Contains(got, "D:done-d") || len(a.started) > 0 {
		t.Fatalf("wrong delivery: %s", got)
	}
}
func TestPushLifecycleWins(t *testing.T) {
	for _, command := range []string{"/stop", "/new"} {
		t.Run(command, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, "")
			send("A")
			tfNext(t, &a.tfAgent, "A")
			old := e.sessions.LookupActive(pushKey)
			send("B")
			send("C")
			send("/push")
			pushAwait(t, a.closing)
			send(command)
			if command == "/stop" {
				p.clearSent()
				send("D")
				if replies := strings.Join(p.getSent(), " "); !strings.Contains(replies, "Previous request") || strings.Contains(replies, "Message received") {
					t.Fatalf("orphaned D: %s", replies)
				}
			}
			release()
			tfWait(t, func() bool { return !old.Busy() })
			if len(a.started) != 0 || a.count.Load() != 1 {
				t.Fatal("revived queue after lifecycle command")
			}
			if command == "/stop" {
				p.clearSent()
				send("/ps after-stop")
				if got := strings.Join(p.getSent(), " "); !strings.Contains(got, "No task is currently running") {
					t.Fatalf("stopped reservation still reported as busy: %s", got)
				}
				send("E")
				tfNext(t, &a.tfAgent, "E").s.finish("E-done")
				qxIdle(t, e, pushKey)
			}
			if command == "/new" && (old.GetAgentSessionID() != "" || e.sessions.LookupActive(pushKey) == old) {
				t.Fatal("old identity resurrected")
			}
		})
	}
}
func TestPushNewDuringQueuedTyping(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	p.typing, p.release = make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(p.release) })
	defer unblock()
	release()
	send("A")
	tfNext(t, &a.tfAgent, "A")
	old := e.sessions.LookupActive(pushKey)
	send("B")
	send("C")
	send("/push")
	pushAwait(t, p.typing)
	send("/new")
	unblock()
	tfWait(t, func() bool { return !old.Busy() })
	if files, err := filepath.Glob(filepath.Join(e.restartNoticeDir(), "*.json")); err != nil || len(files) > 0 {
		t.Fatalf("stale restart notices %v %v", files, err)
	}
	for len(a.started) > 0 {
		if got := <-a.started; !strings.Contains(got.prompt, "B") {
			t.Fatalf("unexpected start after /new: %s", got.prompt)
		}
	}
	if e.sessions.LookupActive(pushKey) == old {
		t.Fatal("new session missing")
	}
}
func TestPushFailureIsReportedToEverySender(t *testing.T) {
	for _, fail := range []string{"close", "resume"} {
		t.Run(fail, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, fail)
			send("A")
			tfNext(t, &a.tfAgent, "A")
			send("B")
			send("C")
			send("/push")
			pushAwait(t, a.closing)
			release()
			qxIdle(t, e, pushKey)
			got := strings.Join(p.getSent(), "\n")
			if strings.Count(got, "not sent") != 2 || !strings.Contains(got, "B:") || !strings.Contains(got, "C:") || len(a.started) > 0 || a.count.Load() != 1 {
				t.Fatalf("lost queue or fallback to fresh backend: %s", got)
			}
		})
	}
}
func TestPushOnlyTargetsCurrentSessionAndTurn(t *testing.T) {
	e, p, a := tfEnv(t, 2)
	tfSend(e, p, "", "A")
	first := tfNext(t, a, "A")
	tfSend(e, p, "", "/push")
	if !tfSaw(p, "No messages") {
		t.Fatal(p.getSent())
	}
	tfSend(e, p, "", "B")
	tfSend(e, p, "", "C")
	tfSend(e, p, "other", "/push")
	for _, disabled := range []string{"push", "stop"} {
		e.SetDisabledCommands([]string{disabled})
		tfSend(e, p, "", "/push")
	}
	e.SetDisabledCommands(nil)
	if !first.s.Alive() {
		t.Fatal("empty, disabled or wrong-session push interrupted A")
	}
	first.s.finish("A-done")
	b := tfNext(t, a, "B")
	if b.s != first.s {
		t.Fatal("unexpected restart")
	}
	tfSend(e, p, "", "/push")
	c := tfNext(t, a, "C")
	if c.s == first.s || first.s.Alive() {
		t.Fatal("inline turn not stopped")
	}
	c.s.finish("C-done")
	qxIdle(t, e, pushKey)
}

func TestPushPermissionKeepsQueue(t *testing.T) {
	e, p, a := tfEnv(t, 1)
	tfSend(e, p, "", "A")
	first := tfNext(t, a, "A")
	tfSend(e, p, "", "B")
	first.s.events <- Event{Type: EventPermissionRequest, RequestID: "p", ToolName: "example"}
	tfWait(t, func() bool { _, pp := e.lookupPending(pushKey); return pp != nil })
	tfSend(e, p, "", "/push")
	if !tfSaw(p, "Cannot interrupt") || !first.s.Alive() {
		t.Fatalf("approval was bypassed: %v", p.getSent())
	}
	tfSend(e, p, "", "deny")
	first.s.finish("A-done")
	b := tfNext(t, a, "B")
	if b.s != first.s {
		t.Fatal("interrupt crossed permission response")
	}
	b.s.finish("B-done")
	qxIdle(t, e, pushKey)
}

type delayedPushRecall struct {
	stubPlatformEngine
	checked, release chan struct{}
}

func (p *delayedPushRecall) IsMessageRecalled(_ context.Context, rc any) (bool, error) {
	if rc != "A" {
		return false, nil
	}
	close(p.checked)
	<-p.release
	return true, nil
}

func TestPushLateRecallDoesNotStopSuccessor(t *testing.T) {
	e, _, a := tfEnv(t, 1)
	p := &delayedPushRecall{stubPlatformEngine: stubPlatformEngine{n: "test"}, checked: make(chan struct{}), release: make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(p.release) })
	defer unblock()
	send := func(body string) {
		e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: pushKey, UserID: "commander", MessageID: body, Content: body, ReplyCtx: body})
	}
	send("A")
	tfNext(t, a, "A")
	returned := make(chan bool, 1)
	go func() { returned <- e.stopCurrentMessageIfRecalled(pushKey) }()
	pushAwait(t, p.checked)
	send("B")
	send("/push")
	b := tfNext(t, a, "B")
	active := e.sessions.LookupActive(pushKey)
	if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: active.ID, RequestID: "after-push", Handoff: "next"}); err != nil {
		t.Fatal(err)
	}
	unblock()
	if <-returned || !b.s.Alive() {
		t.Fatal("late A recall stopped B")
	}
	if _, ok := e.sessions.PendingRotation(pushKey, active.ID); !ok {
		t.Fatal("late A recall cancelled B's switch")
	}
	if err := e.sessions.FinishRotation("after-push", "CANCELLED", "test cleanup"); err != nil {
		t.Fatal(err)
	}
	b.s.finish("done")
	qxIdle(t, e, pushKey)
}

func TestPushDoesNotDonateReplyToCenterOrder(t *testing.T) {
	e, p, a := qxEnv(t)
	tfSend(e, p.tfPlatform, "", "seed")
	tfNext(t, a, "seed").s.finish("ready")
	qxIdle(t, e, pushKey)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reports := make(chan queueTurnReport, 2)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx, func(_ context.Context, _ string, event string, body queueTurnReport) error {
		if event == "finished" {
			reports <- body
		}
		return nil
	})
	x.halt = func(string) (bool, error) { return false, nil }
	if _, code, err := x.accept(queueTurnRequest{ItemID: "q_push", Project: "test", SessionKey: pushKey, Prompt: "order-A"}); err != nil || code != 202 {
		t.Fatalf("order rejected %d %v", code, err)
	}
	tfNext(t, a, "order-A")
	tfSend(e, p.tfPlatform, "", "user-B")
	tfSend(e, p.tfPlatform, "", "/push")
	b := tfNext(t, a, "user-B")
	select {
	case r := <-reports:
		if r.Status != queueReportFailed || r.Reason != "interrupted_by_push" || r.Tail != "" {
			t.Fatalf("wrong order receipt %+v", r)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("no receipt for the interrupted order")
	}
	b.s.finish("reply-B")
	qxIdle(t, e, pushKey)
	if !tfSaw(p.tfPlatform, "reply-B") {
		t.Fatal(p.getSent())
	}
}

func TestPushRejectsAdapterOwnedQueueAndSynchronousSend(t *testing.T) {
	for _, as := range []AgentSession{&pushNative{}, &pushSynchronous{}} {
		e, p, _ := tfEnv(t, 1)
		state := &interactiveState{agentSession: as, push: make(chan pushRequest, 1), pendingMessages: []queuedMessage{{content: "B"}}}
		e.interactiveStates[pushKey] = state
		tfSend(e, p, "", "/push")
		if len(state.push) != 0 || !tfSaw(p, "Cannot interrupt") {
			t.Fatalf("unexpected push into %T: %v", as, p.getSent())
		}
		delete(e.interactiveStates, pushKey)
	}
}

type pushNative struct {
	AgentSession
	DeferredMessageSender
}
type pushSynchronous struct {
	AgentSession
	AgentSessionCanceller
}

func TestPushNewDuringTerminalID(t *testing.T) {
	e, _, a, send, release := pushEnv(t, "")
	a.readingID, a.resumeID = make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(a.resumeID) })
	defer unblock()
	release()
	send("A")
	tfNext(t, &a.tfAgent, "A")
	old := e.sessions.LookupActive(pushKey)
	send("B")
	send("/push")
	b := tfNext(t, &a.tfAgent, "B")
	a.holdID.Store(true)
	b.s.finish("done")
	pushAwait(t, a.readingID)
	send("/new")
	unblock()
	tfWait(t, func() bool { return !old.Busy() })
	if id := old.GetAgentSessionID(); id != "" {
		t.Fatalf("late result restored ID %q", id)
	}
}

func TestPushWithdrawsLastInput(t *testing.T) {
	e, _, a, send, release := pushEnv(t, "")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	send("/push")
	pushAwait(t, a.closing)
	e.ReceiveMessage(&stubPlatformEngine{n: "test"}, &Message{Platform: "test", SessionKey: pushKey, Recalled: true, MessageID: "B"})
	release()
	qxIdle(t, e, pushKey)
	if a.count.Load() != 1 {
		t.Fatal("started a process with no pending messages")
	}
	send("fresh")
	tfNext(t, &a.tfAgent, "fresh").s.finish("done")
	qxIdle(t, e, pushKey)
}

func TestPushStopDuringSuccessor(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	release()
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	send("C")
	send("/push")
	tfNext(t, &a.tfAgent, "B")
	send("/stop")
	qxIdle(t, e, pushKey)
	if got := strings.Join(p.getSent(), " "); len(a.started) > 0 || !strings.Contains(got, "C:") {
		t.Fatalf("C not cancelled: %s", got)
	}
}

func (p *pushPlatform) ReconstructReplyCtx(string) (any, error) { return "cold", nil }

func pushGate() (func(), <-chan struct{}, func()) {
	reached, resume := make(chan struct{}), make(chan struct{})
	return sync.OnceFunc(func() { close(reached); <-resume }), reached, sync.OnceFunc(func() { close(resume) })
}

func pushCheckRefusal(t *testing.T, p *pushPlatform, send func(string)) {
	t.Helper()
	p.clearSent()
	send("D")
	if got := strings.Join(p.getSent(), " "); !strings.Contains(got, "Previous request") || strings.Contains(got, "Message received") {
		t.Fatalf("orphaned D: %s", got)
	}
}

func TestPushStopWhileReportingFailure(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "close")
	hold, blocked, resume := pushGate()
	defer resume()
	p.beforeSend = func(rc any, content string) {
		if rc == "B" && strings.Contains(content, "not sent") {
			hold()
		}
	}
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	send("/push")
	release()
	pushAwait(t, blocked)
	send("/stop")
	pushCheckRefusal(t, p, send)
	resume()
	qxIdle(t, e, pushKey)
	send("E")
	tfNext(t, &a.tfAgent, "E").s.finish("ok")
	qxIdle(t, e, pushKey)
}

func TestPushResetDuringClose(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	send("/push")
	pushAwait(t, a.closing)
	send("/mode default")
	pushCheckRefusal(t, p, send)
	release()
	qxIdle(t, e, pushKey)
	send("E")
	tfNext(t, &a.tfAgent, "E").s.finish("ok")
	qxIdle(t, e, pushKey)
}

func TestPushStopThenRotation(t *testing.T) {
	for _, failure := range []string{"stop", "dead"} {
		t.Run(failure, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, failure)
			send("A")
			tfNext(t, &a.tfAgent, "A")
			old := e.sessions.LookupActive(pushKey)
			send("B")
			send("C")
			send("/push")
			pushAwait(t, a.closing)
			if failure == "stop" {
				send("/stop")
			}
			release()
			tfWait(t, func() bool { return !old.Busy() })
			if failure == "dead" && strings.Count(strings.Join(p.getSent(), " "), "agent session ended") != 2 {
				t.Fatal(p.getSent())
			}
			if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: old.ID, RequestID: "idle", Handoff: "fresh handoff"}); err != nil {
				t.Fatal(err)
			}
			tfNext(t, &a.tfAgent, "fresh handoff").s.finish("done")
			qxIdle(t, e, pushKey)
			want := "A:Session switched"
			if failure == "dead" {
				want = "B:Session switched"
			}
			if got := strings.Join(p.getSent(), " "); !strings.Contains(got, want) {
				t.Fatalf("lost reply route: %s", got)
			}
		})
	}
}

func TestPushStopDuringRotationWindow(t *testing.T) {
	e, _, a, send, release := pushEnv(t, "")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	old := e.sessions.LookupActive(pushKey)
	send("B")
	send("/push")
	pushAwait(t, a.closing)
	send("/stop")
	if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: old.ID, RequestID: "late", Handoff: "late"}); !errors.Is(err, ErrRotationStale) {
		t.Errorf("registration during cancelled drain: %v", err)
	}
	release()
	qxIdle(t, e, pushKey)
}

func TestPushSupplement(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	hold, blocked, resume := pushGate()
	holdB, sendingB, resumeB := pushGate()
	defer resume()
	defer resumeB()
	a.beforeSend = func(text, id string) {
		if text == "extra" {
			hold()
		}
		if id == "B" {
			holdB()
		}
	}
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	done := make(chan struct{})
	go func() { defer close(done); send("/ps extra") }()
	pushAwait(t, blocked)
	send("/push")
	if got := strings.Join(p.getSent(), " "); !strings.Contains(got, "Cannot interrupt") {
		t.Fatalf("accepted push with supplement in flight: %s", got)
	}
	resume()
	pushAwait(t, done)
	tfNext(t, &a.tfAgent, "extra")
	send("/push")
	pushAwait(t, a.closing)
	send("/btw too-early")
	release()
	pushAwait(t, sendingB)
	send("/ps before-B")
	if got := strings.Join(p.getSent(), " "); strings.Count(got, "Cannot send a supplement") != 2 || len(a.started) > 0 {
		t.Fatalf("supplement bypassed queue: %s", got)
	}
	resumeB()
	tfNext(t, &a.tfAgent, "B").s.finish("done")
	qxIdle(t, e, pushKey)
}

func TestPushDuplicateApproval(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	hold, blocked, resume := pushGate()
	defer resume()
	var replies atomic.Int32
	a.permission = func() {
		if replies.Add(1) == 1 {
			hold()
		}
	}
	send("A")
	first := tfNext(t, &a.tfAgent, "A")
	send("B")
	first.s.events <- Event{Type: EventPermissionRequest, RequestID: "p", ToolName: "example"}
	tfWait(t, func() bool { _, pending := e.lookupPending(pushKey); return pending != nil })
	respond := func(text string) {
		e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: pushKey, UserID: "commander", Content: text, ReplyCtx: text, IsPermissionResponse: true})
	}
	done := make(chan struct{})
	go func() { defer close(done); respond("deny") }()
	pushAwait(t, blocked)
	respond("allow")
	send("a separate note")
	if !strings.Contains(strings.Join(p.getSent(), " "), "Your message was not sent") {
		t.Error("unrelated text silently discarded while responding")
	}
	send("/push")
	if replies.Load() != 1 || !strings.Contains(strings.Join(p.getSent(), " "), "Cannot interrupt") {
		t.Fatalf("duplicate permission callback or early push: %d %v", replies.Load(), p.getSent())
	}
	resume()
	pushAwait(t, done)
	send("/push")
	release()
	tfNext(t, &a.tfAgent, "B").s.finish("done")
	qxIdle(t, e, pushKey)
}

func TestPushResetBeforePermission(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	hold, blocked, resume := pushGate()
	defer resume()
	p.beforeSend = func(rc any, content string) {
		if rc == "B" && strings.Contains(content, "before-approval") {
			hold()
		}
	}
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	send("C")
	send("/push")
	release()
	b := tfNext(t, &a.tfAgent, "B")
	b.s.events <- Event{Type: EventText, Content: "before-approval"}
	b.s.events <- Event{Type: EventPermissionRequest, RequestID: "q", ToolName: "example"}
	pushAwait(t, blocked)
	send("/push")
	send("/mode default")
	resume()
	qxIdle(t, e, pushKey)
	if got := strings.Join(p.getSent(), " "); strings.Contains(got, "Permission Request") || strings.Count(got, "C:") != 1 {
		t.Fatalf("wrong cleanup: %s", got)
	}
	send("E")
	tfNext(t, &a.tfAgent, "E").s.finish("ok")
	qxIdle(t, e, pushKey)
}

func TestPushAnswerWhilePermissionHintBlocked(t *testing.T) {
	for _, multi := range []bool{false, true} {
		t.Run(map[bool]string{false: "permission", true: "questions"}[multi], func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, "")
			hold, blocked, resume := pushGate()
			defer resume()
			p.beforeReply = func(rc any, content string) {
				if rc == "first input" {
					hold()
				}
			}
			var replies atomic.Int32
			a.permission = func() { replies.Add(1) }
			send("A")
			first := tfNext(t, &a.tfAgent, "A")
			send("B")
			event := Event{Type: EventPermissionRequest, RequestID: "p", ToolName: "example"}
			answer := "allow"
			if multi {
				event.ToolName = "AskUserQuestion"
				event.Questions = []UserQuestion{{Question: "one"}, {Question: "two"}}
				answer = "second input"
			}
			first.s.events <- event
			tfWait(t, func() bool { _, pending := e.lookupPending(pushKey); return pending != nil })
			done := make(chan struct{})
			go func() { defer close(done); send("first input") }()
			pushAwait(t, blocked)
			e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: pushKey, UserID: "commander", Content: answer, ReplyCtx: answer, IsPermissionResponse: !multi})
			resume()
			pushAwait(t, done)
			if replies.Load() != 1 {
				t.Fatalf("valid answer lost while reply blocked: %d responses", replies.Load())
			}
			send("/push")
			release()
			tfNext(t, &a.tfAgent, "B").s.finish("done")
			qxIdle(t, e, pushKey)
		})
	}
}

func TestPushAttachmentDuringAnswer(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	hold, blocked, resume := pushGate()
	defer resume()
	a.permission = hold
	send("A")
	first := tfNext(t, &a.tfAgent, "A")
	first.s.events <- Event{Type: EventPermissionRequest, RequestID: "p", ToolName: "AskUserQuestion", Questions: []UserQuestion{{Question: "one"}}}
	tfWait(t, func() bool { _, pending := e.lookupPending(pushKey); return pending != nil })
	done := make(chan struct{})
	go func() { defer close(done); send("answer") }()
	pushAwait(t, blocked)
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: pushKey, UserID: "commander", MessageID: "file", ReplyCtx: "file", Files: []FileAttachment{{FileName: "file.txt", Data: []byte("body")}}})
	if !strings.Contains(strings.Join(p.getSent(), " "), "Message received") {
		t.Fatal("attachment silently lost while responding")
	}
	resume()
	pushAwait(t, done)
	send("/push")
	release()
	var b tfStart
	select {
	case b = <-a.started:
	case <-time.After(4 * time.Second):
		t.Fatal("file not delivered")
	}
	if <-a.inputs != "A" || <-a.inputs != "file/file.txt/body" {
		t.Error("attachment or sender lost")
	}
	b.s.finish("done")
	qxIdle(t, e, pushKey)
}

func TestPushRejectsAutomaticStopForOldTurn(t *testing.T) {
	e, _, a, send, release := pushEnv(t, "")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	row := e.queueSessionSnapshot()[pushKey]
	if row.TurnStartedAt == nil || row.LastEventAt == nil {
		t.Fatal("missing turn timestamps")
	}
	x := &queueExecutor{api: &APIServer{engines: map[string]*Engine{"test": e}}, halt: func(string) (bool, error) { return false, nil }}
	stale := queueSessionStopRequest{Project: "test", SessionKey: pushKey, TurnStartedAt: *row.TurnStartedAt, LastEventAt: *row.LastEventAt}
	send("B")
	send("C")
	send("/push")
	pushAwait(t, a.closing)
	if code, err := x.stopSession(context.Background(), stale); code != 409 || !errors.Is(err, errQueueTurnChanged) {
		t.Errorf("old automatic stop accepted during /push: %d %v", code, err)
		release()
		qxIdle(t, e, pushKey)
		return
	}
	if got := e.queueSessionSnapshot()[pushKey]; got.State != "starting" || got.TurnStartedAt != nil {
		t.Fatalf("old turn still visible: %+v", got)
	}
	release()
	b := tfNext(t, &a.tfAgent, "B")
	session := e.sessions.LookupActive(pushKey)
	if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: session.ID, RequestID: "for-b", Handoff: "next"}); err != nil {
		t.Fatal(err)
	}
	if code, _ := x.stopSession(context.Background(), stale); code != 409 {
		t.Fatalf("old stop affected B: %d", code)
	}
	if _, ok := e.sessions.PendingRotation(pushKey, session.ID); !ok {
		t.Fatal("old stop cancelled B's rotation")
	}
	// An ordinary order stop can pass the executor's first receipt check
	// before A is retired. Its asynchronous match must leave B untouched.
	x.items = map[string]*queueExecution{"prior": {
		request: queueTurnRequest{Attempt: "old"}, start: queueTurnReport{TurnID: "A"},
		observation: &queueTurnObservation{}, engine: e, key: pushKey,
	}}
	for _, takeover := range []bool{false, true} {
		code, err := x.stop(context.Background(), queueStopRequest{ItemID: "prior", Attempt: "old", TurnID: "A", LastEventAt: time.Now(), Takeover: takeover})
		if code != 409 || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("stale order stop: %d %v", code, err)
		}
		if _, ok := e.sessions.PendingRotation(pushKey, session.ID); !ok {
			t.Fatalf("stale order stop cancelled B's rotation, takeover=%v", takeover)
		}
	}
	if err := e.sessions.FinishRotation("for-b", "CANCELLED", "cleanup"); err != nil {
		t.Fatal(err)
	}
	b.s.finish("ok")
	tfNext(t, &a.tfAgent, "C").s.finish("ok")
	qxIdle(t, e, pushKey)
}

type pushProbePlatform struct {
	*pushPlatform
	probe func()
}

func (p *pushProbePlatform) IsMessageRecalled(_ context.Context, rc any) (bool, error) {
	if rc == "A" {
		p.probe()
	}
	return false, nil
}

func TestPushLateArrivalAfterWithdrawal(t *testing.T) {
	e, p, a, _, release := pushEnv(t, "")
	hold, blocked, resume := pushGate()
	defer resume()
	platform := &pushProbePlatform{p, hold}
	send := func(text string) {
		e.ReceiveMessage(platform, &Message{Platform: "test", SessionKey: pushKey, UserID: "commander", Content: text, ReplyCtx: text, MessageID: text})
	}
	send("A")
	tfNext(t, &a.tfAgent, "A")
	done := make(chan struct{})
	go func() { defer close(done); send("D") }()
	pushAwait(t, blocked)
	send("B")
	send("/push")
	pushAwait(t, a.closing)
	e.ReceiveMessage(platform, &Message{Platform: "test", SessionKey: pushKey, Recalled: true, MessageID: "B"})
	release()
	qxIdle(t, e, pushKey)
	resume()
	pushAwait(t, done)
	tfNext(t, &a.tfAgent, "D").s.finish("done-d")
	qxIdle(t, e, pushKey)
	if got := strings.Join(p.getSent(), " "); !strings.Contains(got, "D:done-d") || strings.Contains(got, "agent session ended") || len(a.started) != 0 {
		t.Fatalf("delayed input lost: %s", got)
	}
}

// The management API changes only the active pointer. Both logical
// sessions continue to share an interactive key.
func pushSwitchTo(t *testing.T, e *Engine, target *Session) {
	t.Helper()
	w := httptest.NewRecorder()
	body := `{"session_key":"` + pushKey + `","session_id":"` + target.ID + `"}`
	r := httptest.NewRequest("POST", "/", strings.NewReader(body))
	(&ManagementServer{}).handleProjectSessionSwitch(w, r, e)
	if w.Code != 200 || e.sessions.LookupActive(pushKey) != target {
		t.Fatalf("switch failed: %d %s", w.Code, w.Body.String())
	}
}

func TestPushManagementSwitch(t *testing.T) {
	for _, when := range []string{"before-request", "before-detach"} {
		t.Run(when, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, "")
			a.readingID, a.resumeID = make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(a.resumeID) })
			defer resume()
			other := e.sessions.NewSession(pushKey, "other")
			orig := e.sessions.NewSession(pushKey, "orig")
			send("A")
			first := tfNext(t, &a.tfAgent, "A")
			send("B")
			if when == "before-request" {
				pushSwitchTo(t, e, other)
				send("/push")
				if !strings.Contains(strings.Join(p.getSent(), " "), "No messages") {
					t.Fatalf("wrong queue: %v", p.getSent())
				}
			} else {
				a.holdID.Store(true)
				send("/push")
				pushAwait(t, a.readingID)
				pushSwitchTo(t, e, other)
				resume()
				tfWait(t, func() bool {
					return strings.Contains(strings.Join(p.getSent(), " "), "Cannot interrupt") || channelClosedForPush(a.closing)
				})
			}
			if channelClosedForPush(a.closing) || !first.s.Alive() {
				t.Fatal("interrupted the prior session")
			}
			pushSwitchTo(t, e, orig)
			first.s.finish("done-a")
			b := tfNext(t, &a.tfAgent, "B")
			if b.s != first.s {
				t.Fatal("restarted the prior session")
			}
			b.s.finish("done-b")
			qxIdle(t, e, pushKey)
			if len(a.started) != 0 || a.count.Load() != 1 {
				t.Fatal("unexpected extra delivery")
			}
			release()
		})
	}
	for _, path := range []string{"input", "timer", "side-job", "rotation", "stay", "drain"} {
		t.Run(path, func(t *testing.T) { pushSwitchDuringClose(t, path) })
	}
}

func channelClosedForPush(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func pushSwitchDuringClose(t *testing.T, path string) {
	e, p, a, send, release := pushEnv(t, "")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	orig := e.sessions.LookupActive(pushKey)
	send("B")
	send("/push")
	pushAwait(t, a.closing)
	var b tfStart
	if path == "drain" {
		release()
		b = tfNext(t, &a.tfAgent, "B")
	}
	other := e.sessions.NewSession(pushKey, "other")
	p.clearSent()
	switch path {
	case "input", "drain":
		send("D")
		if !other.TryLock() {
			t.Fatal("other session accepted D")
		}
		send("E")
		other.UnlockWithoutUpdate()
		if got := strings.Join(p.getSent(), " "); strings.Count(got, "not sent") != 2 || strings.Contains(got, "Message received") {
			t.Fatalf("wrong session accepted input: %s", got)
		}
		if _, err := e.InjectToBusySession(pushKey, "notify"); err == nil {
			t.Fatal("injection did not report a conflict")
		}
		if path == "drain" {
			send("/ps extra")
			if !strings.Contains(strings.Join(p.getSent(), " "), "Cannot send a supplement") {
				t.Fatal(p.getSent())
			}
		}
	case "timer":
		for _, mute := range []bool{true, false} {
			err := e.ExecuteTimerJob(&TimerJob{ID: "test", SessionKey: pushKey, Prompt: "timer", SessionMode: "reuse", Mute: mute})
			if err == nil || errors.Is(err, ErrQueuedForBusySession) || other.Busy() {
				t.Fatalf("timer falsely delivered or left busy: mute=%v err=%v", mute, err)
			}
		}
	case "side-job":
		if !other.TryLock() {
			t.Fatal("could not reserve other session")
		}
		e.drainOrphanedQueue(other, e.sessions, pushKey, a, "")
		if other.Busy() || len(p.getSent()) > 0 {
			t.Fatalf("other session drained the queue: %v", p.getSent())
		}
	case "rotation":
		_, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: other.ID, RequestID: "wrong", Handoff: "other"})
		if !errors.Is(err, ErrRotationStale) {
			t.Fatalf("other session stole rotation: %v", err)
		}
	case "stay":
		release()
		tfWait(t, func() bool { return !orig.Busy() })
		if got := strings.Join(p.getSent(), " "); !strings.Contains(got, "B:") || !strings.Contains(got, "not sent") || len(a.started) > 0 {
			t.Fatal(got)
		}
		send("D")
		tfNext(t, &a.tfAgent, "D").s.finish("new")
		qxIdle(t, e, pushKey)
		return
	}
	pushSwitchTo(t, e, orig)
	if path != "drain" {
		release()
		b = tfNext(t, &a.tfAgent, "B")
	}
	b.s.finish("done-b")
	qxIdle(t, e, pushKey)
	if len(a.started) > 0 || len(a.inputs) != 2 || a.count.Load() != 2 || strings.Count(strings.Join(p.getSent(), " "), "B:done-b") != 1 {
		t.Fatalf("incorrect handoff: %v", p.getSent())
	}
}

func TestPushSecondaryRecovery(t *testing.T) {
	for _, path := range []string{"limit", "disconnect", "second-close", "inline"} {
		t.Run(path, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, path)
			e.SetMaxToolStepsPerTurn(1)
			hold, blocked, resume := pushGate()
			defer resume()
			a.beforeSend = func(_ string, id string) {
				if path != "inline" && id == "C" {
					hold()
				}
			}
			for _, s := range []string{"A", "B", "C", "D", "/push"} {
				send(s)
				if s == "A" {
					tfNext(t, &a.tfAgent, "A")
				}
			}
			orig := e.sessions.LookupActive(pushKey)
			pushAwait(t, a.closing)
			release()
			turn := tfNext(t, &a.tfAgent, "B")
			if path == "inline" {
				turn.s.finish("done-b")
				turn = tfNext(t, &a.tfAgent, "C")
				if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: orig.ID, RequestID: "inline", Handoff: "must not run"}); err != nil {
					t.Fatal(err)
				}
			}
			if path == "disconnect" {
				_ = turn.s.Close()
			} else {
				for range 2 {
					turn.s.events <- Event{Type: EventToolUse, ToolName: "fixture"}
				}
			}
			if path == "second-close" {
				tfWait(t, func() bool {
					return strings.Count(strings.Join(p.getSent(), " "), "not sent") == 2 || len(a.started) > 0
				})
				if len(a.started) > 0 || a.count.Load() != 2 {
					t.Fatal("resumed despite failed close")
				}
				qxIdle(t, e, pushKey)
				return
			}
			if path == "inline" {
				wake := tfNext(t, &a.tfAgent, "session switch failed")
				if op, err := e.sessions.Rotation("inline"); err != nil || op.Status != "FAILED" {
					t.Fatalf("wrong rotation result: %v %v", op, err)
				}
				wake.s.finish("wake")
			} else {
				pushAwait(t, blocked)
				send("/ps extra")
				if len(a.started) > 0 || !strings.Contains(strings.Join(p.getSent(), " "), "Cannot send a supplement") {
					t.Fatal("supplement overtook C")
				}
				e.sessions.NewSession(pushKey, "other")
				send("E")
				if !strings.Contains(strings.Join(p.getSent(), " "), "not sent") {
					t.Fatal("another session stole the drain")
				}
				pushSwitchTo(t, e, orig)
				resume()
				tfNext(t, &a.tfAgent, "C").s.finish("done-c")
			}
			tfNext(t, &a.tfAgent, "D").s.finish("done-d")
			qxIdle(t, e, pushKey)
			if len(a.started) > 0 || e.sessions.LookupActive(pushKey) != orig || strings.Count(strings.Join(p.getSent(), " "), "D:done-d") != 1 {
				t.Fatalf("lost drain: %v", p.getSent())
			}
		})
	}
}

func TestPushSealedRotation(t *testing.T) {
	for _, path := range []string{"stop", "failed-resume", "failed-rotation"} {
		t.Run(path, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, "")
			hold, blocked, resume := pushGate()
			defer resume()
			a.startCheck = func(id string) error {
				if a.count.Load() == 0 {
					return nil
				}
				if id != "" {
					if path == "failed-resume" {
						return errors.New("failed resume")
					}
					return nil
				}
				hold()
				if path == "failed-rotation" {
					return errors.New("failed candidate")
				}
				return nil
			}
			send("A")
			tfNext(t, &a.tfAgent, "A")
			old := e.sessions.LookupActive(pushKey)
			send("B")
			send("/push")
			pushAwait(t, a.closing)
			if path != "failed-resume" {
				send("/stop")
			}
			release()
			tfWait(t, func() bool { return !old.Busy() })
			p.clearSent()
			result := make(chan error, 1)
			go func() {
				_, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: old.ID, RequestID: "new", Handoff: "fresh handoff"})
				result <- err
			}()
			pushAwait(t, blocked)
			send("D")
			resume()
			err := <-result
			want := "fresh handoff"
			if path == "failed-rotation" {
				want = "session switch failed"
			}
			if (err != nil) != (path == "failed-rotation") || !strings.Contains(strings.Join(p.getSent(), " "), "Message received") {
				t.Fatalf("did not queue D during rotation: %v %v", err, p.getSent())
			}
			tfNext(t, &a.tfAgent, want).s.finish("done")
			tfNext(t, &a.tfAgent, "D").s.finish("done-d")
			qxIdle(t, e, pushKey)
			if len(a.started) > 0 || !strings.Contains(strings.Join(p.getSent(), " "), "D:done-d") {
				t.Fatalf("unexpected delivery: %v", p.getSent())
			}
		})
	}
}

func TestPushImplicitTarget(t *testing.T) {
	for _, path := range []string{"/stop", "/new", "close"} {
		t.Run(path, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, path)
			send("A")
			tfNext(t, &a.tfAgent, "A")
			old := e.sessions.LookupActive(pushKey)
			send("B")
			send("/push")
			pushAwait(t, a.closing)
			if path != "close" {
				send(path)
			}
			release()
			tfWait(t, func() bool { return !old.Busy() })
			p.clearSent()
			if err := e.SendToSession("", "probe"); err == nil || len(p.getSent()) != 0 {
				t.Fatalf("delivered to stopped route: %v", p.getSent())
			}
			other := "test:chat:other"
			e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: other, UserID: "other", ReplyCtx: "X", Content: "X", MessageID: "X"})
			tfNext(t, &a.tfAgent, "X").s.finish("done-x")
			qxIdle(t, e, other)
			if err := e.SendToSession("", "second probe"); err != nil || !strings.Contains(strings.Join(p.getSent(), " "), "X:second probe") {
				t.Fatalf("wrong text target: %v %v", err, p.getSent())
			}
			if dst, err := e.resolveSendTarget("", true); err != nil || dst.replyCtx != "X" {
				t.Fatalf("wrong file target: %v %v", dst.replyCtx, err)
			}
			if _, _, dst, err := e.resolveOutboundSessionTarget("", true); err != nil || dst != "X" {
				t.Fatalf("wrong attachment target: %v %v", dst, err)
			}
		})
	}
}

type pushForceStopAgent struct {
	*pushAgent
	forceStopped atomic.Int32
}

type pushForceStopSession struct {
	*pushSession
	parent *pushForceStopAgent
}

func (s *pushForceStopSession) ForceStop() error {
	s.parent.forceStopped.Add(1)
	return nil
}

func (a *pushForceStopAgent) StartSession(ctx context.Context, id string) (AgentSession, error) {
	sess, err := a.pushAgent.StartSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &pushForceStopSession{pushSession: sess.(*pushSession), parent: a}, nil
}

func TestPushInterruptsBatchInboxDoesNotFinishBatch(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	release()
	e.markPlatformReady(p)
	e.dataDir = t.TempDir()
	if err := e.SetBatchInbox(BatchInboxConfig{
		ChannelPrefix: "test:chat:",
		SessionKey:    pushKey,
		Debounce:      time.Nanosecond,
		MaxWait:       time.Nanosecond,
		Prompt:        "Read batch",
	}); err != nil {
		t.Fatal(err)
	}
	e.ReceiveMessage(p, &Message{
		SessionKey: "test:chat:m1",
		Platform:   "test",
		MessageID:  "m1",
		UserID:     "u1",
		UserName:   "u1",
		Content:    "batch payload",
		ReplyCtx:   "batch-ctx",
	})
	done := make(chan struct{})
	go func() { e.runBatchInbox(); close(done) }()
	batchTurn := tfNext(t, &a.tfAgent, "Read batch")
	// send("B") includes a file attachment so it bypasses batch inbox interception
	// and queues directly onto pushKey; /push interrupts the running batch turn.
	send("B")
	send("/push")
	tfNext(t, &a.tfAgent, "B").s.finish("ok-b")
	<-done
	qxIdle(t, e, pushKey)
	_ = batchTurn
	status := e.batchInbox.status()
	if got := status["paused"]; got != true {
		t.Fatalf("expected interrupted batch to stay paused/retained, status=%v", status)
	}
	if got := status["pending"]; got != 1 {
		t.Fatalf("expected interrupted batch item to remain pending, status=%v", status)
	}
}

func TestPushIdleStopAndLiveStatusAfterSealed(t *testing.T) {
	for _, path := range []string{"stop", "close"} {
		t.Run(path, func(t *testing.T) {
			e, p, a, send, release := pushEnv(t, path)
			var endedHooks atomic.Int32
			hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				endedHooks.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer hookSrv.Close()
			async := false
			e.SetHooks(NewHookManager("push", []HookConfig{{
				Event: string(HookEventSessionEnded),
				Type:  "http",
				URL:   hookSrv.URL,
				Async: &async,
			}}, "sh", "-c", ""))
			send("A")
			tfNext(t, &a.tfAgent, "A")
			old := e.sessions.LookupActive(pushKey)
			send("B")
			send("/push")
			pushAwait(t, a.closing)
			if path == "stop" {
				send("/stop")
			}
			release()
			tfWait(t, func() bool { return !old.Busy() })
			hooksBefore := endedHooks.Load()

			p.clearSent()
			send("/stop")
			got := strings.Join(p.getSent(), " ")
			if strings.Contains(got, e.i18n.T(MsgExecutionStopped)) || !strings.Contains(got, e.i18n.T(MsgNoExecution)) {
				t.Fatalf("idle /stop after sealed push = %q, want MsgNoExecution", got)
			}
			if endedHooks.Load() != hooksBefore {
				t.Fatalf("idle /stop fired duplicate HookEventSessionEnded: before=%d after=%d", hooksBefore, endedHooks.Load())
			}

			// Management detail & list must not report sealed tombstone as live.
			ms := NewManagementServer(0, "tok", nil)
			ms.RegisterEngine("push", e)
			req := httptest.NewRequest(http.MethodGet, "/api/v1/projects/push/sessions/"+old.ID, nil)
			req.Header.Set("Authorization", "Bearer tok")
			rec := httptest.NewRecorder()
			ms.wrap(ms.handleProjectRoutes)(rec, req)
			var detail struct {
				Data struct {
					Live bool `json:"live"`
				} `json:"data"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
				t.Fatalf("decode detail: %v (%s)", err, rec.Body.String())
			}
			if detail.Data.Live {
				t.Fatalf("sealed tombstone reported live=true: %s", rec.Body.String())
			}

			// API server /sessions must not list sealed tombstone as active.
			api := &APIServer{engines: map[string]*Engine{"push": e}}
			req2 := httptest.NewRequest(http.MethodGet, "/sessions", nil)
			rec2 := httptest.NewRecorder()
			api.handleSessions(rec2, req2)
			if strings.Contains(rec2.Body.String(), pushKey) {
				t.Fatalf("api /sessions leaked sealed tombstone: %s", rec2.Body.String())
			}
		})
	}
}

func TestPushCallsForceStopperBeforeClose(t *testing.T) {
	p := &pushPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}
	base := &pushAgent{
		tfAgent: tfAgent{started: make(chan tfStart, 12)},
		closing: make(chan struct{}),
		release: make(chan struct{}),
		resumes: make(chan string, 8),
		inputs:  make(chan string, 8),
	}
	close(base.release)
	a := &pushForceStopAgent{pushAgent: base}
	e := NewEngine("push-force", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.markPlatformReady(p)
	t.Cleanup(func() { e.Stop() })

	send := func(text string) {
		e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: pushKey, UserID: "commander", ReplyCtx: text, Content: text, MessageID: text})
	}
	send("A")
	tfNext(t, &a.tfAgent, "A")
	send("B")
	send("/push")
	tfNext(t, &a.tfAgent, "B").s.finish("ok-b")
	qxIdle(t, e, pushKey)
	if a.forceStopped.Load() == 0 {
		t.Fatal("expected /push detach to call ForceStopper.ForceStop() before Close()")
	}
}

func TestPushUnavailableWhileBlockingSendInFlight(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	release()
	hold, blocked, resume := pushGate()
	defer resume()
	a.beforeSend = func(text, _ string) {
		if text == "A" {
			hold()
		}
	}
	send("A")
	pushAwait(t, blocked)
	send("B")
	p.clearSent()
	send("/push")
	got := strings.Join(p.getSent(), " ")
	if !strings.Contains(got, e.i18n.T(MsgPushUnavailable)) || strings.Contains(got, e.i18n.T(MsgPushRequested)) {
		t.Fatalf("/push while blocking Send in-flight = %q, want MsgPushUnavailable", got)
	}
	resume()
	tfNext(t, &a.tfAgent, "A").s.finish("ok-a")
	tfNext(t, &a.tfAgent, "B").s.finish("ok-b")
	qxIdle(t, e, pushKey)
}

func TestPushDrainDeadBackendClearsPushState(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "dead")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	old := e.sessions.LookupActive(pushKey)
	send("B")
	send("C")
	send("/push")
	pushAwait(t, a.closing)
	release()
	tfWait(t, func() bool { return !old.Busy() })

	e.interactiveMu.Lock()
	state := e.interactiveStates[pushKey]
	e.interactiveMu.Unlock()
	if state == nil {
		t.Fatal("expected sealed route state preserved for rotation")
	}
	state.mu.Lock()
	drain, recov, owner, sealed := state.pushDrain, state.pushRecovery, state.pushOwner, state.pushSealed
	state.mu.Unlock()
	if drain || recov || owner != nil || !sealed {
		t.Fatalf("dead drain left dirty push state: drain=%v recovery=%v owner=%v sealed=%v", drain, recov, owner != nil, sealed)
	}
	if !state.isPushSealedTombstone() || !state.replaceablePushSeal() {
		t.Fatal("dead drain state must be sealed tombstone and replaceable")
	}
	p.clearSent()
	send("/stop")
	if got := strings.Join(p.getSent(), " "); !strings.Contains(got, e.i18n.T(MsgNoExecution)) {
		t.Fatalf("idle /stop after dead drain = %q, want MsgNoExecution", got)
	}
}

func TestPushDrainDeadBackendBlocksSwitchAndRotationDuringNotice(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "dead")
	hold, blocked, resume := pushGate()
	defer resume()
	p.beforeSend = func(rc any, content string) {
		if rc == "B" && strings.Contains(content, "agent session ended") {
			hold()
		}
	}

	send("A")
	tfNext(t, &a.tfAgent, "A")
	old := e.sessions.LookupActive(pushKey)
	send("B")
	send("C")
	send("/push")
	pushAwait(t, a.closing)
	release()
	pushAwait(t, blocked)

	// While reporting dead-backend failure for B, C is still queued and old still holds the lock:
	// 1) ScheduleRotation on old must see pushInProgress (ErrRotationStale).
	if _, err := e.ScheduleRotation(RotateRequest{SessionKey: pushKey, ExpectedSessionID: old.ID, RequestID: "during-dead-notice", Handoff: "next"}); !errors.Is(err, ErrRotationStale) {
		t.Fatalf("ScheduleRotation during dead-drain notice err = %v, want ErrRotationStale", err)
	}
	// 2) Management switch to S2 + message D must be refused with MsgPushConflict and never steal C.
	next := e.sessions.NewSession(pushKey, "next-during-dead")
	p.clearSent()
	send("D")
	if got := strings.Join(p.getSent(), " "); !strings.Contains(got, e.i18n.T(MsgPushConflict)) {
		t.Fatalf("message to switched session during dead-drain notice = %q, want MsgPushConflict", got)
	}
	select {
	case st := <-a.started:
		t.Fatalf("switched session must not start or steal queued input, got %q", st.prompt)
	default:
	}

	resume()
	tfWait(t, func() bool { return !old.Busy() })
	if next.HistoryLen() != 0 {
		t.Fatalf("switched session received leaked history: %v", next.GetHistory(0))
	}
	if !strings.Contains(strings.Join(p.getSent(), " "), "agent session ended") {
		t.Fatalf("expected C dropped notice, got %v", p.getSent())
	}
}

func TestPushSealedTombstoneCleanupAndActiveKeys(t *testing.T) {
	e, _, a, send, release := pushEnv(t, "")
	send("A")
	tfNext(t, &a.tfAgent, "A")
	old := e.sessions.LookupActive(pushKey)
	send("B")
	send("/push")
	pushAwait(t, a.closing)
	send("/stop")
	release()
	tfWait(t, func() bool { return !old.Busy() })

	// 1) Engine.ActiveSessionKeys must exclude sealed tombstones.
	if keys := e.ActiveSessionKeys(); len(keys) != 0 {
		t.Fatalf("ActiveSessionKeys() leaked sealed tombstone: %v", keys)
	}
	// 2) Management GET /api/v1/projects/{name} active_session_keys must exclude sealed tombstones.
	ms := &ManagementServer{engines: map[string]*Engine{"push": e}}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/projects/push", nil)
	rec := httptest.NewRecorder()
	ms.handleProjectRoutes(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/projects/push status=%d body=%s", rec.Code, rec.Body.String())
	}
	var proj struct {
		Data struct {
			ActiveSessionKeys []string `json:"active_session_keys"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &proj); err != nil {
		t.Fatalf("decode project detail: %v (%s)", err, rec.Body.String())
	}
	if len(proj.Data.ActiveSessionKeys) != 0 {
		t.Fatalf("project detail active_session_keys leaked sealed tombstone: %v", proj.Data.ActiveSessionKeys)
	}
	// 3) Subsequent /new (cleanupInteractiveState) must delete the tombstone instead of self-replicating.
	send("/new")
	e.interactiveMu.Lock()
	remaining := e.interactiveStates[pushKey]
	e.interactiveMu.Unlock()
	if remaining != nil {
		t.Fatalf("cleanupInteractiveState(/new) failed to delete sealed tombstone: %+v", remaining)
	}
	// Fresh session works normally after cleanup.
	send("E")
	tfNext(t, &a.tfAgent, "E").s.finish("ok-e")
	qxIdle(t, e, pushKey)
}

func TestPushUnavailableDuringHistoryRecoveryRetrySend(t *testing.T) {
	e, p, a, send, release := pushEnv(t, "")
	release()
	hold, blocked, resume := pushGate()
	defer resume()
	a.beforeSend = func(text, _ string) {
		if strings.Contains(text, "A") && text != "A" {
			// History recovery handoff prompt on the fresh backend.
			hold()
		}
	}

	send("A")
	first := tfNext(t, &a.tfAgent, "A")
	send("B")
	// Trigger ErrAgentHistoryRejected so engine spawns fresh backend and blocks in retrySend.
	first.s.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}
	pushAwait(t, blocked)

	p.clearSent()
	send("/push")
	got := strings.Join(p.getSent(), " ")
	if !strings.Contains(got, e.i18n.T(MsgPushUnavailable)) || strings.Contains(got, e.i18n.T(MsgPushRequested)) {
		t.Fatalf("/push during history recovery retrySend = %q, want MsgPushUnavailable", got)
	}

	resume()
	retry := <-a.started
	retry.s.finish("recovered-a")
	tfNext(t, &a.tfAgent, "B").s.finish("ok-b")
	qxIdle(t, e, pushKey)
}

func TestPushAndBatchInboxDirectPreemptCompatibility(t *testing.T) {
	t.Run("batch_inbox_direct_preempt_retains_batch", func(t *testing.T) {
		e, p, a := qxEnv(t)
		c, _, stops := directPreemptTestCenter(t, e)
		c.spawn = func(f func()) { f() }
		if err := e.SetBatchInbox(BatchInboxConfig{
			ChannelPrefix: "test:chat:", SessionKey: directPreemptTestKey,
			Debounce: time.Nanosecond, MaxWait: time.Nanosecond, Prompt: "BATCH HOLD",
		}); err != nil {
			t.Fatal(err)
		}
		e.markPlatformReady(p)
		e.ReceiveMessage(p, &Message{
			SessionKey: "test:chat:sender", Platform: "test", MessageID: "batch-record",
			UserID: "sender", Content: "durable record", ReplyCtx: tfContext{"chat", "", "root"},
		})
		done := make(chan struct{})
		go func() { defer close(done); e.runBatchInbox() }()
		old := tfNext(t, a, "BATCH HOLD").s
		id := postDirectPreemptTestOrder(t, c)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c.step(ctx)
		if stops.Load() != 1 || old.Alive() {
			t.Fatalf("batch turn was not stopped: alive=%v stop calls=%d", old.Alive(), stops.Load())
		}
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("preempted batch did not exit")
		}
		got := e.batchInbox.status()
		if got["running"] != false || got["in_flight"] != 0 || got["paused"] != true || got["pending"] != 1 {
			t.Fatalf("preempted batch should retain records and pause: %+v", got)
		}
		c.step(ctx)
		tfNext(t, a, "NEW ORDER").s.finish("NEW-DONE")
		tfWait(t, func() bool { return c.lookup(id).Status == queueStatusDone })
		qxIdle(t, e, directPreemptTestKey)
	})

	t.Run("push_drain_blocks_direct_preempt", func(t *testing.T) {
		e, _, a, send, release := pushEnv(t, "")
		release()
		send("A")
		tfNext(t, &a.tfAgent, "A")
		session := e.sessions.LookupActive(pushKey)
		if session == nil {
			t.Fatal("no active session")
		}
		msg := &Message{
			Platform: "test", SessionKey: pushKey, MessageID: "timer-queued",
			UserID: "timer", UserName: "timer", Content: "TIMER QUEUED", ReplyCtx: "timer-ctx",
		}
		if err := e.queueScheduledForBusySession(&pushPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}}, msg, session, e.sessions, pushKey, e.agent, ""); !errors.Is(err, ErrQueuedForBusySession) {
			t.Fatalf("queue scheduled prompt = %v, want ErrQueuedForBusySession", err)
		}
		send("/push")
		timerTurn := tfNext(t, &a.tfAgent, "TIMER QUEUED")
		pushFlags := func() (bool, bool) {
			e.interactiveMu.Lock()
			st := e.interactiveStates[pushKey]
			e.interactiveMu.Unlock()
			if st == nil {
				return false, false
			}
			st.mu.Lock()
			defer st.mu.Unlock()
			return st.pushDrain, st.directPreempted
		}
		tfWait(t, func() bool {
			drain, _ := pushFlags()
			return drain
		})
		session.mu.Lock()
		started, source := session.queueTurnStart, session.queueTurnSource
		session.mu.Unlock()
		if source != "timer" {
			t.Fatalf("drained push turn source = %q, want timer", source)
		}
		api := &APIServer{engines: map[string]*Engine{"push": e}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }
		code, err := exec.stopSession(context.Background(), queueSessionStopRequest{
			Project: "push", SessionKey: pushKey, TurnStartedAt: started, Preempt: true,
		})
		if code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("direct preempt during push drain = HTTP %d, %v; want 409 errQueueTurnChanged", code, err)
		}
		if drain, preempted := pushFlags(); !drain || preempted {
			t.Fatalf("push drain state changed by direct preempt: drain=%v preempted=%v", drain, preempted)
		}
		if !session.Busy() {
			t.Fatal("direct preempt ended the push drain session")
		}
		timerTurn.s.finish("timer-done")
		qxIdle(t, e, pushKey)
	})
}

func TestPushAndManualStopSealsPushState(t *testing.T) {
	sealedState := func(t *testing.T, e *Engine, old *interactiveState) *interactiveState {
		t.Helper()
		e.interactiveMu.Lock()
		st := e.interactiveStates[pushKey]
		e.interactiveMu.Unlock()
		if st == nil || st == old || !st.isPushSealedTombstone() {
			t.Fatalf("manual stop did not replace push state with sealed tombstone: %+v", st)
		}
		st.mu.Lock()
		sealed, stopped, backend, pending := st.pushSealed, st.stopped, st.agentSession, len(st.pendingMessages)
		st.mu.Unlock()
		if !sealed || !stopped || backend != nil || pending != 0 {
			t.Fatalf("tombstone fields invalid: sealed=%v stopped=%v backend=%v pending=%d", sealed, stopped, backend, pending)
		}
		old.mu.Lock()
		oldStopped, oldPending := old.stopped, len(old.pendingMessages)
		old.mu.Unlock()
		if !oldStopped || oldPending != 0 {
			t.Fatalf("old push state leaked: stopped=%v pending=%d", oldStopped, oldPending)
		}
		return st
	}

	t.Run("push_drain", func(t *testing.T) {
		e, p, a, send, release := pushEnv(t, "")
		release()
		send("A")
		tfNext(t, &a.tfAgent, "A")
		send("B")
		send("C")
		send("/push")
		tfNext(t, &a.tfAgent, "B")
		e.interactiveMu.Lock()
		old := e.interactiveStates[pushKey]
		e.interactiveMu.Unlock()
		if old == nil {
			t.Fatal("missing push drain state")
		}
		tfWait(t, func() bool {
			old.mu.Lock()
			defer old.mu.Unlock()
			return old.pushDrain
		})
		p.clearSent()
		send("/stop")
		st := sealedState(t, e, old)
		_ = st
		got := strings.Join(p.getSent(), " ")
		if !strings.Contains(got, e.i18n.T(MsgExecutionStopped)) {
			t.Fatalf("/stop during push drain did not acknowledge stop: %s", got)
		}
		if len(a.started) != 0 {
			t.Fatal("manual stop resumed a queued push drain turn")
		}
		p.clearSent()
		send("/stop")
		got = strings.Join(p.getSent(), " ")
		if !strings.Contains(got, e.i18n.T(MsgNoExecution)) || strings.Contains(got, e.i18n.T(MsgExecutionStopped)) {
			t.Fatalf("idle /stop after sealed push = %q, want MsgNoExecution", got)
		}
		qxIdle(t, e, pushKey)
	})

	t.Run("push_recovery", func(t *testing.T) {
		e, p, a, send, release := pushEnv(t, "")
		send("A")
		tfNext(t, &a.tfAgent, "A")
		send("B")
		send("C")
		send("/push")
		pushAwait(t, a.closing)
		e.interactiveMu.Lock()
		old := e.interactiveStates[pushKey]
		e.interactiveMu.Unlock()
		if old == nil {
			t.Fatal("missing push recovery state")
		}
		old.mu.Lock()
		recovering := old.pushRecovery
		old.mu.Unlock()
		if !recovering {
			t.Fatal("expected push state to be in recovery before close acknowledges")
		}
		if !e.stopManualInteractiveSession(pushKey, e.interactiveKeyForSessionKey(pushKey)) {
			t.Fatal("stopManualInteractiveSession returned false during push recovery")
		}
		sealedState(t, e, old)
		p.clearSent()
		send("/stop")
		got := strings.Join(p.getSent(), " ")
		if !strings.Contains(got, e.i18n.T(MsgNoExecution)) || strings.Contains(got, e.i18n.T(MsgExecutionStopped)) {
			t.Fatalf("second /stop after sealed push = %q, want MsgNoExecution", got)
		}
		session := e.sessions.LookupActive(pushKey)
		if session == nil {
			t.Fatal("missing active session during push recovery")
		}
		release()
		tfWait(t, func() bool { return !session.Busy() })
		if len(a.started) != 0 {
			t.Fatal("manual stop resumed a queued turn")
		}
	})
}

func TestPushPsAndDirectPreemptMutualExclusion(t *testing.T) {
	setupPreemptibleTimerState := func(t *testing.T) (*Engine, *pushPlatform, *pushAgent, AgentSession, *Session, *interactiveState, time.Time, func()) {
		t.Helper()
		e, p, a, _, release := pushEnv(t, "")
		session := e.sessions.GetOrCreateActive(pushKey)
		if !session.TryLock() {
			t.Fatal("failed to lock test session")
		}
		started := time.Now().UTC().Add(-time.Second)
		session.setQueueTurn(started, "timer", "", time.Minute)
		iKey := e.interactiveKeyForSessionKey(pushKey)
		as, err := a.StartSession(context.Background(), "")
		if err != nil {
			session.Unlock()
			t.Fatal(err)
		}
		state := &interactiveState{
			agentSession:     as,
			logicalSessionID: session.ID,
			platform:         p,
			replyCtx:         "ctx",
			stopCh:           make(chan struct{}),
		}
		e.interactiveMu.Lock()
		e.interactiveStates[iKey] = state
		e.interactiveMu.Unlock()
		return e, p, a, as, session, state, started, release
	}

	t.Run("ps_in_flight_blocks_direct_preempt", func(t *testing.T) {
		e, _, a, as, session, state, started, release := setupPreemptibleTimerState(t)
		unlocked := false
		defer func() {
			release()
			if !unlocked {
				session.Unlock()
			}
		}()
		hold, blocked, resume := pushGate()
		defer resume()
		a.beforeSend = func(text, _ string) {
			if text == "ps text" {
				hold()
			}
		}
		resCh := make(chan MsgKey, 1)
		go func() { resCh <- state.sendSupplement(session, "ps text") }()
		pushAwait(t, blocked)

		api := &APIServer{engines: map[string]*Engine{"push": e}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }
		type stopResult struct {
			code int
			err  error
		}
		stopCh := make(chan stopResult, 1)
		go func() {
			code, err := exec.stopSession(context.Background(), queueSessionStopRequest{
				Project: "push", SessionKey: pushKey, TurnStartedAt: started, Preempt: true,
			})
			stopCh <- stopResult{code, err}
		}()
		var sr stopResult
		select {
		case sr = <-stopCh:
		case <-time.After(time.Second):
			resume()
			sr = stopResult{code: http.StatusAccepted}
		}
		if sr.code != http.StatusConflict || !errors.Is(sr.err, errQueueTurnChanged) {
			t.Fatalf("direct preempt during /ps = HTTP %d %v, want 409 errQueueTurnChanged", sr.code, sr.err)
		}
		state.mu.Lock()
		preempted := state.directPreempted
		state.mu.Unlock()
		if preempted {
			t.Fatal("direct preempt marked state during in-flight /ps")
		}
		if !as.Alive() || !session.Busy() {
			t.Fatal("direct preempt interrupted backend or session during /ps")
		}
		resume()
		if got := <-resCh; got != MsgPsSent {
			t.Fatalf("sendSupplement = %v, want MsgPsSent", got)
		}
		if source := e.queueSessionSnapshot()[pushKey].TurnSource; source != "human" {
			t.Fatalf("TurnSource after /ps = %q, want human", source)
		}
		unlocked = true
		session.Unlock()
	})

	t.Run("direct_preempt_rejects_ps", func(t *testing.T) {
		e, _, a, as, session, state, started, release := setupPreemptibleTimerState(t)
		unlocked := false
		defer func() {
			release()
			if !unlocked {
				session.Unlock()
			}
		}()
		api := &APIServer{engines: map[string]*Engine{"push": e}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }
		stopDone := make(chan error, 1)
		go func() {
			_, err := exec.stopSession(context.Background(), queueSessionStopRequest{
				Project: "push", SessionKey: pushKey, TurnStartedAt: started, Preempt: true,
			})
			stopDone <- err
		}()
		pushAwait(t, a.closing) // Close is in flight and blocked until release
		tfWait(t, func() bool { return session.isDirectPreempted() })
		if !as.Alive() || !session.Busy() {
			t.Fatal("preempt teardown settled before Close release; backend/session should still be live and busy")
		}
		if got := state.sendSupplement(session, "late ps"); got != MsgPsNoSession {
			t.Fatalf("sendSupplement after direct preempt = %v, want MsgPsNoSession", got)
		}
		select {
		case input := <-a.inputs:
			t.Fatalf("sendSupplement sent %q to backend after direct preempt", input)
		default:
		}
		if len(a.started) != 0 {
			t.Fatal("backend Send invoked after direct preempt")
		}
		release()
		unlocked = true
		session.Unlock()
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("stopSession(Preempt) = %v, want nil", err)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("direct preempt stop did not complete after Close released")
		}
	})
}

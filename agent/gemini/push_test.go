package gemini

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type pushReply struct{ id, body string }
type pushPlatform struct{ replies chan pushReply }

func (*pushPlatform) Name() string                    { return "push-test" }
func (*pushPlatform) Start(core.MessageHandler) error { return nil }
func (*pushPlatform) Stop() error                     { return nil }
func (p *pushPlatform) Reply(_ context.Context, rc any, body string) error {
	p.replies <- pushReply{rc.(string), body}
	return nil
}
func (p *pushPlatform) Send(ctx context.Context, rc any, body string) error {
	return p.Reply(ctx, rc, body)
}

// The fixture reads the real CLI stdin. The first process never emits a
// result. A second process can succeed only with the original --resume ID.
func TestGeminiPushCLI(t *testing.T) {
	if os.Getenv("CC_TEST_GEMINI_PUSH") != "1" {
		return
	}
	input, _ := io.ReadAll(os.Stdin)
	if strings.Contains(string(input), "fail-before-init") {
		fmt.Fprintln(os.Stderr, "test initialization failure")
		os.Exit(1)
	}
	if strings.Contains(string(input), "after-failure") {
		fmt.Println(`{"type":"init","session_id":"fresh-id"}`)
		fmt.Println(`{"type":"message","role":"assistant","content":"fresh-reply"}`)
		fmt.Println(`{"type":"result","status":"success"}`)
		os.Exit(0)
	}
	fmt.Println(`{"type":"init","session_id":"push-conversation"}`)
	if strings.Contains(string(input), "hold-forever") {
		time.Sleep(time.Minute)
		os.Exit(1)
	}
	if !strings.Contains(strings.Join(os.Args, " "), "--resume push-conversation") || !strings.Contains(string(input), "urgent-input") || strings.Contains(string(input), "/push") {
		os.Exit(2)
	}
	fmt.Println(`{"type":"message","role":"assistant","content":"urgent-delivered"}`)
	fmt.Println(`{"type":"result","status":"success"}`)
	os.Exit(0)
}

const pushKey = "push-test:chat:user"

func newPushEngine(t *testing.T) (*core.Engine, *pushPlatform, func(string, string)) {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	p := &pushPlatform{make(chan pushReply, 24)}
	a := &Agent{cmd: bin, cliExtraArgs: []string{"-test.run=^TestGeminiPushCLI$", "--"}, configEnv: []string{"CC_TEST_GEMINI_PUSH=1", "GORACE=atexit_sleep_ms=0"}, workDir: dir, activeIdx: -1}
	e := core.NewEngine("push-test", a, []core.Platform{p}, filepath.Join(dir, "sessions.json"), core.LangEnglish)
	t.Cleanup(func() { _ = e.Stop() })

	send := func(id, body string) {
		e.ReceiveMessage(p, &core.Message{Platform: p.Name(), UserID: "user", SessionKey: pushKey, MessageID: id, ReplyCtx: id, Content: body})
	}
	return e, p, send
}

func TestGeminiPushInterruptsAndResumes(t *testing.T) {
	e, p, send := newPushEngine(t)
	send("first", "hold-forever")
	checkPushResume(t, e, p, send)
}

func TestGeminiPushAfterFailedInit(t *testing.T) {
	for _, path := range []string{"reply", "interrupt"} {
		t.Run(path, func(t *testing.T) {
			e, p, send := newPushEngine(t)
			send("first", "fail-before-init")
			old := e.GetSessions().LookupActive(pushKey)
			waitIdle := func(s *core.Session) {
				t.Helper()
				deadline := time.Now().Add(5 * time.Second)
				for s.Busy() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if s.Busy() {
					t.Fatal("session stayed busy")
				}
			}
			waitIdle(old)
			if old.GetAgentSessionID() != "" {
				t.Fatal("unexpected ID after failed init")
			}
			fresh := e.GetSessions().NewSession(pushKey, "fresh")
			if path == "interrupt" {
				send("running", "hold-forever")
				checkPushResume(t, e, p, send)
				return
			}
			send("second", "after-failure")
			waitIdle(fresh)
			var got int
			for len(p.replies) > 0 {
				r := <-p.replies
				if r.id == "second" && strings.Contains(r.body, "fresh-reply") {
					got++
				}
			}
			last := fresh.GetHistory(1)
			if got != 1 || fresh.GetAgentSessionID() != "fresh-id" || old.GetAgentSessionID() != "" || len(last) != 1 || !strings.Contains(last[0].Content, "fresh-reply") {
				t.Fatalf("new session lost reply: count=%d id=%q history=%v", got, fresh.GetAgentSessionID(), last)
			}
		})
	}
}

func checkPushResume(t *testing.T, e *core.Engine, p *pushPlatform, send func(string, string)) {
	t.Helper()
	session := e.GetSessions().GetOrCreateActive(pushKey)
	deadline := time.Now().Add(5 * time.Second)
	for session.GetAgentSessionID() != "push-conversation" {
		if time.Now().After(deadline) {
			t.Fatal("missing Gemini init")
		}
		time.Sleep(time.Millisecond)
	}
	send("next", "urgent-input")
	send("command", "/push")
	timeout := time.After(6 * time.Second)
	for {
		select {
		case reply := <-p.replies:
			if strings.Contains(reply.body, "urgent-delivered") {
				if reply.id != "next" {
					t.Fatalf("wrong reply target: %+v", reply)
				}
				for session.Busy() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if session.Busy() || session != e.GetSessions().LookupActive(pushKey) {
					t.Fatal("logical session changed or still locked")
				}
				return
			}
		case <-timeout:
			t.Fatal("no resumed reply")
		}
	}
}

func TestGeminiPushCloseTimeoutIsNotSuccess(t *testing.T) {
	gs, err := newGeminiSession(context.Background(), "unused", nil, t.TempDir(), "", "", "", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	gs.wg.Add(1)
	defer gs.wg.Done()
	if err := gs.closeWithin(time.Millisecond); err == nil {
		t.Fatal("reported termination with reader still running")
	}
}

func TestGeminiCloseWithinIdempotent(t *testing.T) {
	gs, err := newGeminiSession(context.Background(), "unused", nil, t.TempDir(), "", "", "", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := gs.closeWithin(time.Second); err != nil {
		t.Fatalf("first closeWithin: %v", err)
	}
	if err := gs.closeWithin(time.Second); err != nil {
		t.Fatalf("second closeWithin: %v", err)
	}
}

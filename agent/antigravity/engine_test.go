package antigravity

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type observedAgy struct {
	bin     string
	args    []string
	env     []string
	workDir string
	started chan *antigravitySession
}

func (*observedAgy) CompressCommand() string { return "/compact" }

func (a *observedAgy) Name() string                                                  { return "antigravity" }
func (a *observedAgy) Stop() error                                                   { return nil }
func (a *observedAgy) ListSessions(context.Context) ([]core.AgentSessionInfo, error) { return nil, nil }
func (a *observedAgy) StartSession(ctx context.Context, id string) (core.AgentSession, error) {
	session, err := newAntigravitySession(ctx, a.bin, a.args, a.workDir, "", "yolo", id, a.env, 0)
	if err == nil {
		a.started <- session
	}
	return session, err
}

type agyTestReply struct{ key, content string }
type agyTestPlatform struct{ replies chan agyTestReply }

func (*agyTestPlatform) Name() string                    { return "agy-test" }
func (*agyTestPlatform) Start(core.MessageHandler) error { return nil }
func (*agyTestPlatform) Stop() error                     { return nil }
func (p *agyTestPlatform) Reply(_ context.Context, ctx any, content string) error {
	p.replies <- agyTestReply{ctx.(string), content}
	return nil
}
func (p *agyTestPlatform) Send(ctx context.Context, replyCtx any, content string) error {
	return p.Reply(ctx, replyCtx, content)
}
func (*agyTestPlatform) TopicSession(ctx any) (string, string, int) {
	key := ctx.(string)
	if group, thread, ok := strings.Cut(key, ":thread:"); ok {
		return group, thread, 2
	}
	return "", "", 0
}

type agyEngineTest struct {
	engine   *core.Engine
	agent    *observedAgy
	platform *agyTestPlatform
	seq      atomic.Int64
}

func newAgyEngineTest(t *testing.T, extraEnv ...string) *agyEngineTest {
	t.Helper()
	bin, args, env := fakeAgyArgs(t)
	a := &observedAgy{bin: bin, args: args, env: append(env, extraEnv...), workDir: t.TempDir(), started: make(chan *antigravitySession, 8)}
	p := &agyTestPlatform{replies: make(chan agyTestReply, 32)}
	e := core.NewEngine("antigravity-test", a, []core.Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), core.Language("en"))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Stop() })
	return &agyEngineTest{engine: e, agent: a, platform: p}
}

func (h *agyEngineTest) message(key, prompt string) {
	msg := &core.Message{
		Platform: h.platform.Name(), MessageID: fmt.Sprint(h.seq.Add(1)),
		SessionKey: key, UserID: "test-user", Content: prompt, ReplyCtx: key,
	}
	go h.engine.ReceiveMessage(h.platform, msg)
}

func (h *agyEngineTest) started(t *testing.T) *antigravitySession {
	t.Helper()
	select {
	case session := <-h.agent.started:
		return session
	case <-time.After(5 * time.Second):
		t.Fatal("no agy process started")
		return nil
	}
}

func (h *agyEngineTest) reply(t *testing.T, contains string) agyTestReply {
	t.Helper()
	deadline := time.After(6 * time.Second)
	for {
		select {
		case r := <-h.platform.replies:
			if strings.Contains(strings.ToLower(r.content), strings.ToLower(contains)) {
				return r
			}
		case <-deadline:
			t.Fatalf("no reply containing %q", contains)
			return agyTestReply{}
		}
	}
}

func assertAgyClosed(t *testing.T, s *antigravitySession) {
	t.Helper()
	select {
	case <-s.done:
		if s.Alive() {
			t.Fatal("exited session reported alive")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("agy process still running")
	}
}

func assertAgyResumed(t *testing.T, previous, next *antigravitySession) {
	t.Helper()
	id := previous.CurrentSessionID()
	if id == "" || next.cmd.Process.Pid == previous.cmd.Process.Pid || next.CurrentSessionID() != id {
		t.Fatalf("expected a new PID resuming %q: old=%d new=%d current=%q", id, previous.cmd.Process.Pid, next.cmd.Process.Pid, next.CurrentSessionID())
	}
	for i, arg := range next.cmd.Args {
		if arg == "--conversation" && next.cmd.Args[i+1] == id {
			return
		}
	}
	t.Fatalf("missing --conversation %s in %v", id, next.cmd.Args)
}

func TestAntigravityEngine_IdleReapsAndResumes(t *testing.T) {
	h := newAgyEngineTest(t)
	h.engine.SetAgentSessionIdleTimeout(150 * time.Millisecond)
	const key = "agy-test:group:user"
	h.message(key, "first turn")
	first := h.started(t)
	h.reply(t, "OK-1")
	assertAgyClosed(t, first)
	h.message(key, "more after idle")
	second := h.started(t)
	h.reply(t, "OK-1")
	assertAgyResumed(t, first, second)
}

func TestAntigravityEngine_CrashRestartsWithConversation(t *testing.T) {
	h := newAgyEngineTest(t)
	const key = "agy-test:group:user"
	h.message(key, "CRASH-TEST in a new conversation")
	first := h.started(t)
	h.reply(t, "process exited before result")
	assertAgyClosed(t, first)
	h.message(key, "try the next turn")
	second := h.started(t)
	h.reply(t, "OK-1")
	assertAgyResumed(t, first, second)
}

func TestAntigravityEngine_StopInterruptsActiveTurn(t *testing.T) {
	release := filepath.Join(t.TempDir(), "never-released")
	h := newAgyEngineTest(t, "AGY_RELEASE_FILE="+release)
	const key = "agy-test:group:user"
	h.message(key, "first turn")
	first := h.started(t)
	h.reply(t, "OK-1")
	h.message(key, "STOP-TEST")
	// The helper emits "started" while the turn stays active. Wait for the
	// session to observe an active turn before delivering the real command.
	deadline := time.Now().Add(4 * time.Second)
	for {
		first.mu.Lock()
		active := first.turn != nil
		first.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second turn never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.message(key, "/stop")
	h.reply(t, "execution stopped")
	assertAgyClosed(t, first)
	h.message(key, "resume after stop")
	second := h.started(t)
	h.reply(t, "OK-1")
	assertAgyResumed(t, first, second)
}

func TestAntigravityEngine_TopicsUseIndependentProcesses(t *testing.T) {
	release := filepath.Join(t.TempDir(), "release")
	h := newAgyEngineTest(t, "AGY_RELEASE_FILE="+release)
	firstKey, secondKey := "agy-test:group:thread:1", "agy-test:group:thread:2"
	h.message(firstKey, "TOPIC-HOLD")
	first := h.started(t)
	h.message(secondKey, "TOPIC-HOLD")
	second := h.started(t)
	if first.cmd.Process.Pid == second.cmd.Process.Pid || !first.Alive() || !second.Alive() {
		t.Fatal("topics did not start independent agy processes concurrently")
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	a, b := h.reply(t, "OK-1"), h.reply(t, "OK-1")
	if a.key == b.key || first.CurrentSessionID() == second.CurrentSessionID() {
		t.Fatalf("topics shared delivery or conversation: %+v %+v", a, b)
	}
}

func TestAntigravityEngine_ToolStepLimitTerminatesAndResumes(t *testing.T) {
	h := newAgyEngineTest(t, "AGY_TEST_STEP_LIMIT=1")
	h.engine.SetMaxToolStepsPerTurn(20)
	h.engine.SetAutoCompressConfig(true, 200000, 0)
	const key = "agy-test:group:user"

	waitIdle := func() {
		t.Helper()
		session := h.engine.GetSessions().GetOrCreateActive(key)
		deadline := time.Now().Add(5 * time.Second)
		for session.Busy() {
			if time.Now().After(deadline) {
				t.Fatal("session remained busy")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	h.message(key, "TOOL-STEPS-20")
	first := h.started(t)
	h.reply(t, "ALL-20-TOOLS")
	waitIdle()
	if !first.Alive() {
		t.Fatal("exactly 20 tool calls should finish in the resident process")
	}

	h.message(key, "TOOL-STEPS-25")
	deadline := time.After(6 * time.Second)
notice:
	for {
		select {
		case reply := <-h.platform.replies:
			if strings.Contains(reply.content, "ALL-25-TOOLS") {
				t.Fatal("all 25 tools ran without the guard stopping the subprocess")
			}
			if strings.Contains(reply.content, "This turn stopped after exceeding 20 tool calls.") {
				if strings.Contains(reply.content, "codex") {
					t.Fatalf("tool step limit notice still references codex: %s", reply.content)
				}
				break notice
			}
		case <-deadline:
			t.Fatal("tool step limit notice missing")
		}
	}
	assertAgyClosed(t, first)
	waitIdle()
	progress, err := os.ReadFile(filepath.Join(h.agent.workDir, "last-tool-step"))
	if err != nil || string(progress) != "21" {
		t.Fatalf("subprocess reached tool step %q, want 21 and then exit: %v", progress, err)
	}
	if usage := first.GetContextUsage(); usage == nil || usage.UsedTokens != 255000 {
		t.Fatalf("interrupted turn should have reported over-threshold context: %+v", usage)
	}
	select {
	case unexpected := <-h.agent.started:
		t.Fatalf("aborted turn reopened a new process to compress: %v", unexpected)
	default:
	}

	h.message(key, "/compact")
	resumed := h.started(t)
	h.reply(t, "COMPACT-REACHED")
	waitIdle()
	assertAgyResumed(t, first, resumed)
	h.message(key, "normal message after compact")
	h.reply(t, "OK-2")
	waitIdle()
}

func TestAntigravityEngine_DefaultUnlimitedAllowsOver20ToolSteps(t *testing.T) {
	h := newAgyEngineTest(t, "AGY_TEST_STEP_LIMIT=1")
	// Intentionally leave SetMaxToolStepsPerTurn uncalled: the engine's default
	// zero limit must let antigravity turns run past the old 20-step cap.
	const key = "agy-test:group:user"
	h.message(key, "TOOL-STEPS-25")
	first := h.started(t)
	deadline := time.After(6 * time.Second)
allTools:
	for {
		select {
		case reply := <-h.platform.replies:
			if strings.Contains(reply.content, "exceeding") || strings.Contains(reply.content, "超步数") || strings.Contains(strings.ToLower(reply.content), "codex") {
				t.Fatalf("unexpected tool step limit notice on default unlimited turn: %s", reply.content)
			}
			if strings.Contains(reply.content, "ALL-25-TOOLS") {
				break allTools
			}
		case <-deadline:
			t.Fatal("ALL-25-TOOLS missing under default unlimited limit")
		}
	}
	session := h.engine.GetSessions().GetOrCreateActive(key)
	deadlineIdle := time.Now().Add(5 * time.Second)
	for session.Busy() {
		if time.Now().After(deadlineIdle) {
			t.Fatal("session remained busy")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !first.Alive() {
		t.Fatal("default unlimited turn must not kill the resident process after 20 tool steps")
	}
	progress, err := os.ReadFile(filepath.Join(h.agent.workDir, "last-tool-step"))
	if err != nil || string(progress) != "25" {
		t.Fatalf("subprocess reached tool step %q, want 25: %v", progress, err)
	}
	select {
	case extra := <-h.platform.replies:
		if strings.Contains(extra.content, "exceeding") || strings.Contains(extra.content, "超步数") || strings.Contains(strings.ToLower(extra.content), "codex") {
			t.Fatalf("unexpected tool step limit notice after turn: %s", extra.content)
		}
	default:
	}
}

func TestIndependentReview_ManualCompactRearmsIdleReaping(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		t.Run(fmt.Sprintf("interrupted=%t", interrupted), func(t *testing.T) {
			h := newAgyEngineTest(t, "AGY_TEST_STEP_LIMIT=1", "GORACE=atexit_sleep_ms=0")
			h.engine.SetMaxToolStepsPerTurn(20)
			h.engine.SetAgentSessionIdleTimeout(200 * time.Millisecond)
			const key = "agy-test:group:user"
			if interrupted {
				h.message(key, "TOOL-STEPS-25")
			} else {
				h.message(key, "TOOL-STEPS-20")
			}
			before := h.started(t)
			if interrupted {
				h.reply(t, "This turn stopped after exceeding 20 tool calls.")
				assertAgyClosed(t, before)
			} else {
				h.reply(t, "ALL-20-TOOLS")
			}
			session := h.engine.GetSessions().GetOrCreateActive(key)
			deadline := time.Now().Add(3 * time.Second)
			for session.Busy() && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if session.Busy() {
				t.Fatal("previous turn did not release the session")
			}
			h.message(key, "/compact")
			after := before
			if interrupted {
				after = h.started(t)
			}
			h.reply(t, "COMPACT-REACHED")
			select {
			case <-after.done:
			case <-time.After(time.Second):
				t.Fatal("agy process remains running after compact and the idle timeout")
			}
		})
	}
}

func TestAntigravityEngine_SignatureHistoryRecovery(t *testing.T) {
	h := newAgyEngineTest(t)
	h.engine.SetAgentSessionIdleTimeout(150 * time.Millisecond)
	const key = "agy-test:signature-test-group:user"
	h.message(key, "Previous request with useful state")
	first := h.started(t)
	h.reply(t, "OK-1")
	assertAgyClosed(t, first)

	h.message(key, "GSIG-RECOVER current request")
	poisoned := h.started(t)
	fresh := h.started(t)
	if notice := h.reply(t, "fresh conversation"); notice.key != key {
		t.Fatalf("recovery notice escaped the test group: %+v", notice)
	}
	if reply := h.reply(t, "RECOVERY-OK"); reply.key != key {
		t.Fatalf("handoff reply escaped the test group: %+v", reply)
	}
	assertAgyResumed(t, first, poisoned)
	assertAgyClosed(t, poisoned)
	if fresh.CurrentSessionID() == "" || fresh.CurrentSessionID() == first.CurrentSessionID() {
		t.Fatalf("fresh conversation ID = %q; previous was %q", fresh.CurrentSessionID(), first.CurrentSessionID())
	}
	handoff, err := os.ReadFile(filepath.Join(h.agent.workDir, "signature-handoff"))
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"Previous request with useful state", "OK-1", "GSIG-RECOVER current request", "Check the current state before repeating", "Partial assistant output before the failure", "Prior attempt emitted text"} {
		if !strings.Contains(string(handoff), expected) {
			t.Errorf("handoff missing %q", expected)
		}
	}
	if strings.Count(string(handoff), "GSIG-RECOVER current request") != 1 {
		t.Fatal("handoff duplicated the current request")
	}

	assertAgyClosed(t, fresh)
	h.message(key, "continue after idle")
	next := h.started(t)
	h.reply(t, "OK-1")
	assertAgyResumed(t, fresh, next)
}

func TestAntigravityEngine_SignatureRecoveryGuards(t *testing.T) {
	for _, tc := range []struct {
		name, prompt, want string
		candidates         int
	}{
		{"unrelated 400", "GSIG-OTHER-400", "invalid model", 0},
		{"second signature rejection", "GSIG-REPEAT", "missing a thought_signature", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newAgyEngineTest(t)
			h.engine.SetAgentSessionIdleTimeout(150 * time.Millisecond)
			const key = "agy-test:signature-test-group:user"
			h.message(key, "Warm up")
			start := h.started(t)
			h.reply(t, "OK-1")
			assertAgyClosed(t, start)

			h.message(key, tc.prompt)
			rejected := h.started(t)
			for range tc.candidates {
				h.started(t)
			}
			h.reply(t, tc.want)
			assertAgyResumed(t, start, rejected)
			select {
			case next := <-h.agent.started:
				t.Fatalf("unexpected recovery process PID %d", next.cmd.Process.Pid)
			case <-time.After(75 * time.Millisecond):
			}
		})
	}
}

func TestAntigravityEngine_PushResumesQueuedInput(t *testing.T) {
	h := newAgyEngineTest(t, "AGY_RELEASE_FILE="+filepath.Join(t.TempDir(), "hold"))
	const key = "agy-test:group:user"
	h.message(key, "STOP-TEST")
	old := h.started(t)
	deadline := time.Now().Add(4 * time.Second)
	for old.CurrentSessionID() == "" {
		if time.Now().After(deadline) {
			t.Fatal("agent did not publish a conversation")
		}
		time.Sleep(time.Millisecond)
	}
	h.message(key, "next task")
	h.reply(t, "message received")
	h.message(key, "/push")
	next := h.started(t)
	assertAgyClosed(t, old)
	assertAgyResumed(t, old, next)
	h.reply(t, "OK-1")
}

package antigravity

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/agent/antigravityhook"
	"github.com/chenhg5/cc-connect/core"
)

func TestSlugify(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"cc-connect", "cc-connect"},
		{"Daily", "daily"},
		{"My Project", "my-project"},
		{"hello_world", "hello-world"},
		{"Test.123", "test-123"},
		{"---weird---", "weird"},
		{"", "project"},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := slugify(tt.input)
			if got != tt.want {
				t.Errorf("slugify(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestNormalizeMode(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"default", "default"},
		{"yolo", "yolo"},
		{"auto", "yolo"},
		{"force", "yolo"},
		{"plan", "plan"},
		{"sandbox", "plan"},
		{"invalid", "default"},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := normalizeMode(tt.input)
			if got != tt.want {
				t.Errorf("normalizeMode(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestBuildAntigravityArgs_StreamAndWrapper(t *testing.T) {
	got := buildAntigravityArgs([]string{"--verbose"}, "gemini-4-neon-high", "plan", "", "/tmp/agy-config")
	want := []string{"--verbose", "--gemini_dir=/tmp/agy-config", "--print-timeout=24h", "--model", "gemini-4-neon-high", "--sandbox", "--input-format", "stream-json", "--output-format", "stream-json", "-p="}
	if !slices.Equal(got, want) {
		t.Fatalf("new-session args = %q, want %q", got, want)
	}
	gotResumed := buildAntigravityArgs([]string{"--verbose"}, " config-model ", "plan", "sid-1", "/tmp/agy-config")
	wantResumed := []string{"--verbose", "--gemini_dir=/tmp/agy-config", "--print-timeout=24h", "--conversation", "sid-1", "--model", "config-model", "--sandbox", "--input-format", "stream-json", "--output-format", "stream-json", "-p="}
	if !slices.Equal(gotResumed, wantResumed) {
		t.Fatalf("resumed args = %q, want %q", gotResumed, wantResumed)
	}
	for _, tc := range []struct {
		name      string
		extra     []string
		model     string
		wantFlag  string
		wantCount int
	}{
		{"configured", nil, "configured", "configured", 1},
		{"explicit_double_eq", []string{"--model=explicit"}, "configured", "explicit", 1},
		{"explicit_double_flag", []string{"--model", "explicit"}, "configured", "explicit", 1},
		{"explicit_single_eq", []string{"-model=explicit"}, "configured", "explicit", 1},
		{"explicit_single_flag", []string{"-model", "explicit"}, "configured", "explicit", 1},
		{"after_double_dash", []string{"--", "--model=positional"}, "configured", "configured", 2},
		{"empty_model", nil, "   ", "", 0},
	} {
		args := buildAntigravityArgs(tc.extra, tc.model, "yolo", "", "")
		joined := strings.Join(args, " ")
		count := strings.Count(joined, "-model")
		if count != tc.wantCount || (tc.wantFlag != "" && !strings.Contains(joined, tc.wantFlag)) {
			t.Fatalf("%s model args = %q (count=%d), want count=%d containing %q", tc.name, args, count, tc.wantCount, tc.wantFlag)
		}
	}
}

func TestStartSession_NewSessionWrapperReceivesModel(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "argv.txt")
	wrapper := filepath.Join(dir, "agy-bili")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argsFile + "\nexit 0\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		model     string
		providers []core.ProviderConfig
		activeIdx int
		wantModel string
	}{
		{"direct_model", "gemini-4-neon-high", nil, -1, "gemini-4-neon-high"},
		{"provider_model", "", []core.ProviderConfig{{Name: "p1", Model: "provider-model"}}, 0, "provider-model"},
		{"whitespace_provider_keeps_agent_model", "gemini-4-neon-high", []core.ProviderConfig{{Name: "p1", Model: "   "}}, 0, "gemini-4-neon-high"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(argsFile)
			a := &Agent{
				workDir:   dir,
				model:     tc.model,
				providers: tc.providers,
				activeIdx: tc.activeIdx,
				mode:      "yolo",
				cmd:       wrapper,
			}
			sess, err := a.StartSession(context.Background(), "")
			if err != nil {
				t.Fatalf("StartSession failed: %v", err)
			}
			defer sess.Close()
			for range sess.Events() {
			}
			raw, err := os.ReadFile(argsFile)
			if err != nil {
				t.Fatalf("wrapper did not record argv: %v", err)
			}
			lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
			if !slices.Contains(lines, "--model") || !slices.Contains(lines, tc.wantModel) {
				t.Fatalf("wrapper argv missing configured model %q: %q", tc.wantModel, lines)
			}
			if slices.Contains(lines, "--conversation") {
				t.Fatalf("new_session unexpectedly passed --conversation: %q", lines)
			}
		})
	}
}

const fixtureConversationID = "00000000-0000-4000-8000-000000000001"

const fixtureMissingSignature = "INVALID_ARGUMENT (code 400): Function call is missing a thought_signature in functionCall parts. Additional data, function call `default_api:read_file`, position 2."

func TestAgyHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_AGY_HELPER") != "1" {
		return
	}
	data, err := os.ReadFile(os.Getenv("AGY_FIXTURE"))
	if err != nil {
		t.Fatal(err)
	}
	recordings := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(recordings) != 9 {
		t.Fatalf("unexpected fixture count: %d", len(recordings))
	}

	id := fmt.Sprintf("fixture-pid-%d", os.Getpid())
	resumed := false
	for i, arg := range os.Args {
		if arg == "--conversation" {
			resumed = true
			id = os.Args[i+1]
		}
	}
	printRecord := func(line string) {
		fmt.Println(strings.ReplaceAll(line, fixtureConversationID, id))
	}
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 4096), 1<<20)
	for i := 0; in.Scan(); i++ {
		var request struct {
			Event   string
			Message struct {
				Role    string
				Content []struct{ Text string }
			}
		}
		if err := json.Unmarshal(in.Bytes(), &request); err != nil {
			t.Fatal(err)
		}
		if request.Event != "user" || request.Message.Role != "user" || len(request.Message.Content) != 1 {
			t.Fatalf("bad input: %s", in.Text())
		}
		prompt := request.Message.Content[0].Text
		if i == 0 {
			printRecord(recordings[0])
		}
		switch {
		case strings.Contains(prompt, "GSIG-RECOVER") && resumed, strings.Contains(prompt, "GSIG-REPEAT"):
			if strings.Contains(prompt, "GSIG-RECOVER") {
				fmt.Println(`{"event":"step_update","step_update":{"step_type":"agent_response","text_delta":"Prior attempt emitted text"}}`)
				fmt.Println(`{"event":"step_update","step_update":{"step_type":"run_command","step_index":8,"state":"ACTIVE","tool_info":{"name":"run_command"}}}`)
			}
			fmt.Printf(`{"event":"result","result":{"conversation_id":%q,"status":"ERROR","error":%q}}`+"\n", id, fixtureMissingSignature)
			continue
		case strings.Contains(prompt, "GSIG-OTHER-400"):
			fmt.Printf(`{"event":"result","result":{"conversation_id":%q,"status":"ERROR","error":%q}}`+"\n", id, "INVALID_ARGUMENT (code 400): invalid model")
			continue
		case strings.Contains(prompt, "GSIG-RECOVER"):
			if err := os.WriteFile(filepath.Join(".", "signature-handoff"), []byte(prompt), 0600); err != nil {
				t.Fatal(err)
			}
			fmt.Printf(`{"event":"result","result":{"conversation_id":%q,"status":"SUCCESS","response":"RECOVERY-OK"}}`+"\n", id)
			continue
		case strings.Contains(prompt, "TOOL-STEPS-20"), strings.Contains(prompt, "TOOL-STEPS-25"):
			n := 20
			if strings.Contains(prompt, "TOOL-STEPS-25") {
				n = 25
				fmt.Printf(`{"event":"step_update","step_update":{"conversation_id":%q,"step_index":0,"state":"DONE","step_type":"agent_response","usage":{"input_tokens":25000,"cache_read_tokens":230000}}}`+"\n", id)
			}
			for step := 1; step <= n; step++ {
				if err := os.WriteFile("last-tool-step", []byte(fmt.Sprint(step)), 0600); err != nil {
					t.Fatal(err)
				}
				for _, state := range []string{"ACTIVE", "DONE"} {
					fmt.Printf(`{"event":"step_update","step_update":{"conversation_id":%q,"step_index":%d,"state":%q,"step_type":"run_command","tool_info":{"name":"run_command"}}}`+"\n", id, step, state)
				}
				if step == 21 {
					time.Sleep(500 * time.Millisecond) // next tool must never start under the guard
				}
			}
			fmt.Printf(`{"event":"result","result":{"conversation_id":%q,"status":"SUCCESS","response":"ALL-%d-TOOLS"}}`+"\n", id, n)
			continue
		case prompt == "/compact" && os.Getenv("AGY_TEST_STEP_LIMIT") == "1":
			fmt.Printf(`{"event":"step_update","step_update":{"conversation_id":%q,"step_index":1,"state":"DONE","step_type":"checkpoint"}}`+"\n", id)
			fmt.Printf(`{"event":"result","result":{"conversation_id":%q,"status":"SUCCESS","response":"COMPACT-REACHED"}}`+"\n", id)
			continue
		case strings.HasPrefix(prompt, "NDJSON-"):
			mebibytes := 9
			if strings.HasPrefix(prompt, "NDJSON-11MIB") {
				mebibytes = 11
			}
			if prompt == "NDJSON-11MIB-STDERR" {
				fmt.Fprintln(os.Stderr, "fixture warning on stderr")
			}
			fmt.Printf(`{"event":"step_update","step_update":{"step_type":"agent_response","text_delta":"%s"}}`+"\n", strings.Repeat("x", mebibytes<<20))
			fmt.Println(`{"event":"result","result":{"status":"SUCCESS","response":"large record complete"}}`)
			continue
		case prompt == "FILL-EVENT-BUFFER":
			for range 128 {
				fmt.Println(`{"event":"step_update","step_update":{"step_type":"agent_response","text_delta":"buffered"}}`)
			}
			continue
		case strings.Contains(prompt, "CRASH-TEST"):
			os.Exit(9)
		case strings.Contains(prompt, "STOP-TEST"), strings.Contains(prompt, "TOPIC-HOLD"):
			// ACK only after the subprocess has read the input and started its
			// turn, then wait for Close (or a test-controlled release file).
			fmt.Printf("{\"event\":\"step_update\",\"step_update\":{\"step_type\":\"agent_response\",\"text_delta\":\"started\"}}\n")
			for {
				if _, err := os.Stat(os.Getenv("AGY_RELEASE_FILE")); err == nil {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
		case strings.Contains(prompt, "PERMISSION-TEST"):
			hookInput := fmt.Sprintf(`{"conversationId":%q,"stepIdx":1,"toolCall":{"name":"view_file","args":{"AbsolutePath":"/test/fixture.txt"}}}`, id)
			var response bytes.Buffer
			err := antigravityhook.Relay(strings.NewReader(hookInput), &response, os.Getenv(antigravityhook.EnvAddress), os.Getenv(antigravityhook.EnvToken))
			if err != nil || !strings.Contains(response.String(), `"decision":"allow"`) {
				t.Fatalf("permission round-trip: %v, %s", err, response.String())
			}
		}
		start, end := 1, 5
		if i > 0 {
			start, end = 5, 9
		}
		for _, record := range recordings[start:end] {
			printRecord(record)
		}
	}
	if err := in.Err(); err != nil {
		t.Fatal(err)
	}
	os.Exit(0)
}

func fakeAgyArgs(t *testing.T) (string, []string, []string) {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	fixture, err := filepath.Abs("testdata/agy-1.5.12.stdout.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	return bin, []string{"-test.run=^TestAgyHelperProcess$", "--"}, []string{"GO_WANT_AGY_HELPER=1", "AGY_FIXTURE=" + fixture}
}

func startFakeAgy(t *testing.T, mode, resume string) *antigravitySession {
	t.Helper()
	bin, args, env := fakeAgyArgs(t)
	s, err := newAntigravitySession(context.Background(), bin, args, t.TempDir(), "", mode, resume, env, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func nextAgyEvent(t *testing.T, s *antigravitySession) core.Event {
	t.Helper()
	select {
	case event, ok := <-s.Events():
		if !ok {
			t.Fatal("agy session closed early")
		}
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for agy event")
		return core.Event{}
	}
}

func awaitAgyResult(t *testing.T, s *antigravitySession, want string) core.Event {
	t.Helper()
	var text strings.Builder
	for {
		event := nextAgyEvent(t, s)
		switch event.Type {
		case core.EventText:
			text.WriteString(event.Content)
		case core.EventError:
			t.Fatal(event.Error)
		case core.EventResult:
			if !event.Done || event.Content != want || text.String() != want {
				t.Fatalf("text = %q, result = %+v, want %q", text.String(), event, want)
			}
			return event
		}
	}
}

func TestAntigravitySession_ReusesProcess(t *testing.T) {
	s := startFakeAgy(t, "yolo", core.ContinueSession)
	if got := s.CurrentSessionID(); got != "" {
		t.Fatalf("ContinueSession should be fresh, got %q", got)
	}
	pid := s.cmd.Process.Pid
	if err := s.Send("first prompt", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	first := awaitAgyResult(t, s, "OK-1\n")
	if err := s.Send("second prompt", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	second := awaitAgyResult(t, s, "OK-2\n")
	if !s.Alive() || first.SessionID != second.SessionID || second.SessionID != fmt.Sprintf("fixture-pid-%d", pid) {
		t.Fatalf("process/conversation changed across turns: %d, %q, %q", pid, first.SessionID, second.SessionID)
	}
	if first.InputTokens != 20574 || second.InputTokens != 2169 || second.CacheReadInputTokens != 18517 {
		t.Fatalf("per-turn usage: %+v / %+v", first, second)
	}
}

func TestAntigravitySession_ResumePassesConversationID(t *testing.T) {
	s := startFakeAgy(t, "yolo", "conversation-1")
	if err := s.Send("resume", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	if event := awaitAgyResult(t, s, "OK-1\n"); event.SessionID != "conversation-1" {
		t.Fatalf("resume = %q", event.SessionID)
	}
}

func TestAntigravitySession_PermissionBridge(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	s := startFakeAgy(t, "default", "")
	if s.permissionBridge == nil {
		t.Fatal("missing default-mode bridge")
	}
	if _, err := os.Stat(filepath.Join(s.permissionBridge.AgyConfigDir(), "config", "hooks.json")); err != nil {
		t.Fatal(err)
	}
	if err := s.Send("PERMISSION-TEST", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	for {
		event := nextAgyEvent(t, s)
		if event.Type == core.EventError || event.Type == core.EventResult {
			t.Fatalf("missing permission request: %+v", event)
		}
		if event.Type == core.EventPermissionRequest {
			if event.ToolName != "view_file" || event.ToolInputRaw["AbsolutePath"] != "/test/fixture.txt" {
				t.Fatalf("permission event = %+v", event)
			}
			if err := s.RespondPermission(event.RequestID, core.PermissionResult{Behavior: "allow"}); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	awaitAgyResult(t, s, "OK-1\n")
	if err := s.Send("PERMISSION-TEST again", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	event := nextAgyEvent(t, s)
	if event.Type != core.EventPermissionRequest {
		t.Fatalf("second permission event = %+v", event)
	}
	if err := s.RespondPermission(event.RequestID, core.PermissionResult{Behavior: "allow"}); err != nil {
		t.Fatal(err)
	}
	awaitAgyResult(t, s, "OK-2\n")
}

func TestAntigravitySession_NonDefaultModes(t *testing.T) {
	for _, mode := range []string{"yolo", "plan"} {
		t.Run(mode, func(t *testing.T) {
			s := startFakeAgy(t, mode, "")
			if s.permissionBridge != nil {
				t.Fatal("unexpected permission bridge")
			}
			if err := s.RespondPermission("req", core.PermissionResult{Behavior: "allow"}); err == nil {
				t.Fatal("unexpected permission response accepted")
			}
		})
	}
}

func TestAgent_CompressCommand(t *testing.T) {
	a := &Agent{}
	if got := a.CompressCommand(); got != "/compact" {
		t.Fatalf("CompressCommand() = %q, want /compact", got)
	}
}

func TestAntigravitySession_ContextUsageAndCheckpointReset(t *testing.T) {
	as := &antigravitySession{
		events: make(chan core.Event, 16),
		done:   make(chan struct{}),
		ctx:    context.Background(),
	}
	as.chatID.Store("conv-resumed")
	as.turn = &agyTurn{}
	var cumulative agyUsage

	// Simulated resumed turn: step_update has real incremental step usage, while
	// result.usage carries lifetime cumulative totals (40M+).
	as.handleReadLoopLine([]byte(`{"event":"step_update","step_update":{"conversation_id":"conv-resumed","step_index":101,"state":"DONE","step_type":"agent_response","text_delta":"ok","usage":{"input_tokens":15000,"output_tokens":300,"cache_read_tokens":190000,"cache_creation_tokens":5000}}}`), &cumulative)
	cu := as.GetContextUsage()
	if cu == nil || cu.UsedTokens != 210300 || cu.InputTokens != 15000 || cu.CachedInputTokens != 190000 || cu.CacheCreationInputTokens != 5000 {
		t.Fatalf("unexpected ContextUsage before compact: %+v", cu)
	}

	as.handleReadLoopLine([]byte(`{"event":"result","result":{"conversation_id":"conv-resumed","status":"SUCCESS","response":"ok","usage":{"input_tokens":40315256,"output_tokens":2241833,"cache_read_tokens":372594484}}}`), &cumulative)
	// Drain text event then verify result uses step usage, not 40M cumulative spike.
	var res core.Event
	for {
		ev := <-as.events
		if ev.Type == core.EventResult {
			res = ev
			break
		}
	}
	if res.InputTokens != 15000 || res.OutputTokens != 300 || res.CacheReadInputTokens != 190000 || res.CacheCreationInputTokens != 5000 || res.ContextUsage == nil || res.ContextUsage.UsedTokens != 210300 {
		t.Fatalf("resumed turn leaked cumulative usage: %+v", res)
	}

	// Simulated /compact turn emits a checkpoint step, clearing cached context usage.
	as.turn = &agyTurn{}
	as.handleReadLoopLine([]byte(`{"event":"step_update","step_update":{"conversation_id":"conv-resumed","step_index":103,"state":"DONE","step_type":"checkpoint","usage":{"input_tokens":3000,"output_tokens":500,"cache_read_tokens":207000}}}`), &cumulative)
	if cu := as.GetContextUsage(); cu != nil {
		t.Fatalf("expected nil ContextUsage after checkpoint, got %+v", cu)
	}
	as.handleReadLoopLine([]byte(`{"event":"result","result":{"conversation_id":"conv-resumed","status":"SUCCESS","response":"","usage":{"input_tokens":40318256,"output_tokens":2242333,"cache_read_tokens":372801484}}}`), &cumulative)
}

func TestAntigravityToolUseWithoutStepIndex(t *testing.T) {
	as := &antigravitySession{ctx: context.Background(), turn: &agyTurn{}, events: make(chan core.Event, 10)}
	var usage agyUsage
	for _, step := range []string{
		`"state":"ACTIVE","step_index":0`, `"state":"DONE","step_index":0`,
		`"state":"ACTIVE"`, `"state":"ACTIVE"`, `"state":"DONE"`, `"state":"DONE"`,
		`"state":"DONE"`,
	} {
		as.handleReadLoopLine([]byte(`{"event":"step_update","step_update":{"step_type":"run_command","tool_info":{"name":"run_command"},`+step+`}}`), &usage)
	}
	if got := len(as.events); got != 4 {
		t.Fatalf("tool events = %d, want indexed zero, two paired unindexed calls and one standalone finish", got)
	}
	for range 4 {
		if got := <-as.events; got.Type != core.EventToolUse || got.ToolName != "run_command" {
			t.Fatalf("unexpected tool event: %+v", got)
		}
	}
}

func TestAntigravityV1521ToolAndCompactReplay(t *testing.T) {
	raw, err := os.ReadFile("testdata/agy-1.5.21-tool-and-compact.stdout.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	as := &antigravitySession{ctx: context.Background(), turn: &agyTurn{}, events: make(chan core.Event, 16)}
	var cumulative agyUsage
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		if as.turn == nil {
			as.turn = &agyTurn{}
		}
		as.handleReadLoopLine([]byte(line), &cumulative)
	}
	var tools int
	var results []core.Event
	for len(as.events) > 0 {
		event := <-as.events
		switch event.Type {
		case core.EventToolUse:
			if event.ToolName != "run_command" {
				t.Fatalf("tool name = %s", event.ToolName)
			}
			tools++
		case core.EventResult:
			results = append(results, event)
		}
	}
	if tools != 1 || len(results) != 2 {
		t.Fatalf("captured tool events=%d results=%d; want 1 and 2", tools, len(results))
	}
	first, compact := results[0], results[1]
	if strings.TrimSpace(first.Content) != "CCQ_AGY_1521_OK" || first.ContextUsage == nil ||
		first.ContextUsage.UsedTokens != 22596 || first.ContextUsage.CachedInputTokens != 20271 {
		t.Fatalf("tool turn lost last-call usage or marker: %+v usage=%+v", first, first.ContextUsage)
	}
	if compact.SessionID != first.SessionID || !compact.Done || compact.ContextUsage != nil || as.GetContextUsage() != nil {
		t.Fatalf("checkpoint did not preserve the session and reset occupancy: %+v", compact)
	}
}

func TestAntigravityStreamRecordLimit(t *testing.T) {
	t.Run("below", func(t *testing.T) {
		s := startFakeAgy(t, "yolo", "")
		if err := s.Send("NDJSON-9MIB", "", nil, nil); err != nil {
			t.Fatal(err)
		}
		for {
			event := nextAgyEvent(t, s)
			if event.Type == core.EventError {
				t.Fatal(event.Error)
			}
			if event.Type == core.EventResult {
				if event.Content != "large record complete" {
					t.Fatalf("result = %+v", event)
				}
				break
			}
		}
	})
	t.Run("above", func(t *testing.T) {
		s := startFakeAgy(t, "yolo", "")
		if err := s.Send("NDJSON-11MIB", "", nil, nil); err != nil {
			t.Fatal(err)
		}
		for {
			event := nextAgyEvent(t, s)
			if event.Type == core.EventResult {
				t.Fatal("oversize record was accepted")
			}
			if event.Type == core.EventError {
				if !strings.Contains(event.Error.Error(), "token too long") {
					t.Fatalf("wanted scanner limit error, got %v", event.Error)
				}
				break
			}
		}
		assertAgyClosed(t, s)
	})
}

func TestR2MixedStepIndexOnOneTool(t *testing.T) {
	cases := []struct {
		name  string
		steps []string
		want  int
	}{
		{"indexed start", []string{`"state":"ACTIVE","step_index":17`, `"state":"DONE"`}, 1},
		{"indexed finish", []string{`"state":"ACTIVE"`, `"state":"DONE","step_index":17`, `"state":"DONE","step_index":17`}, 1},
		{"consecutive same tool", []string{
			`"state":"ACTIVE","step_index":0`, `"state":"DONE"`,
			`"state":"ACTIVE"`, `"state":"DONE","step_index":1`,
		}, 2},
		{"parallel known indices", []string{
			`"state":"ACTIVE","step_index":7`, `"state":"ACTIVE","step_index":8`,
			`"state":"DONE","step_index":8`, `"state":"DONE"`,
			`"state":"DONE","step_index":7`,
		}, 2},
		{"parallel ambiguous finish", []string{
			`"state":"ACTIVE","step_index":7`, `"state":"ACTIVE","step_index":8`,
			`"state":"DONE"`, `"state":"DONE","step_index":8`, `"state":"DONE","step_index":7`,
		}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			as := &antigravitySession{ctx: context.Background(), turn: &agyTurn{}, events: make(chan core.Event, len(tc.steps))}
			var usage agyUsage
			for _, step := range tc.steps {
				as.handleReadLoopLine([]byte(`{"event":"step_update","step_update":{"step_type":"tool","tool_name":"run_command",`+step+`}}`), &usage)
			}
			if got := len(as.events); got != tc.want {
				t.Fatalf("tool events = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestR6OversizedRecordReportsScannerErrorWithStderr(t *testing.T) {
	s := startFakeAgy(t, "yolo", "")
	if err := s.Send("NDJSON-11MIB-STDERR", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	for {
		event := nextAgyEvent(t, s)
		switch event.Type {
		case core.EventResult:
			t.Fatal("oversized stdout record unexpectedly completed")
		case core.EventError:
			if event.Error == nil || !strings.Contains(event.Error.Error(), "token too long") {
				t.Fatalf("stderr masked the scanner error: %v", event.Error)
			}
			return
		}
	}
}

func TestR6ResumedCompactReportsCheckpointUsage(t *testing.T) {
	previous := &core.ContextUsage{UsedTokens: 89000}
	as := &antigravitySession{
		ctx: context.Background(), events: make(chan core.Event, 4), lastUsage: previous,
		turn: &agyTurn{contextUsage: previous},
	}
	as.chatID.Store("resumed")
	var cumulative agyUsage // zero at the start of the resumed subprocess
	checkpoint := []byte(`{"event":"step_update","step_update":{"conversation_id":"resumed","step_type":"checkpoint","step_index":7,"state":"DONE","usage":{"input_tokens":81,"output_tokens":13,"cache_read_tokens":207,"cache_creation_tokens":9}}}`)
	as.handleReadLoopLine(checkpoint, &cumulative)
	as.handleReadLoopLine(checkpoint, &cumulative)
	if as.GetContextUsage() != nil || as.turn.contextUsage != nil {
		t.Fatal("checkpoint did not clear the previous context snapshot")
	}
	as.handleReadLoopLine([]byte(`{"event":"result","result":{"conversation_id":"resumed","status":"SUCCESS","usage":{"input_tokens":42000081,"output_tokens":390013,"cache_read_tokens":68000207,"cache_creation_tokens":40009}}}`), &cumulative)
	if len(as.events) != 2 {
		t.Fatalf("want one compact and one result, got %d events", len(as.events))
	}
	if event := <-as.Events(); event.Type != core.EventCompact || event.SessionID != "resumed" {
		t.Fatalf("unexpected checkpoint: %+v", event)
	}
	select {
	case event := <-as.Events():
		if event.Type != core.EventResult || !event.Done || event.SessionID != "resumed" || event.ContextUsage != nil {
			t.Fatalf("unexpected compact result: %+v", event)
		}
		if event.InputTokens != 81 || event.OutputTokens != 13 || event.CacheReadInputTokens != 207 || event.CacheCreationInputTokens != 9 {
			t.Fatalf("compact reported historical usage: input=%d output=%d cache_read=%d cache_creation=%d",
				event.InputTokens, event.OutputTokens, event.CacheReadInputTokens, event.CacheCreationInputTokens)
		}
	default:
		t.Fatal("missing compact result")
	}
}

func TestR6CloseUnblocksFullEventBuffer(t *testing.T) {
	s := startFakeAgy(t, "yolo", "")
	if err := s.Send("FILL-EVENT-BUFFER", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(3 * time.Second)
	for len(s.events) < cap(s.events) {
		select {
		case <-deadline:
			t.Fatal("helper did not fill the event buffer")
		case <-time.After(time.Millisecond):
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Close()
	}()
	select {
	case <-done:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("Close waited for an event buffer that was no longer being drained")
	}
	for event := range s.Events() {
		if event.Type == core.EventError {
			t.Fatalf("explicit Close produced an error event: %v", event.Error)
		}
	}
}

func TestR6CloseSuppressesProcessExitError(t *testing.T) {
	s := startFakeAgy(t, "yolo", "")
	if err := s.Send("STOP-TEST", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	for nextAgyEvent(t, s).Content != "started" {
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for event := range s.Events() {
		if event.Type == core.EventError {
			t.Fatalf("explicit Close produced an error event: %v", event.Error)
		}
	}
}

func TestEventCompact_CheckpointDeduplication(t *testing.T) {
	as := &antigravitySession{ctx: context.Background(), events: make(chan core.Event, 8), turn: &agyTurn{}}
	as.chatID.Store("sid")
	var usage agyUsage
	for _, fields := range []string{`"step_index":1,"state":"ACTIVE"`, `"step_index":1`, `"step_index":1,"state":"DONE"`, `"step_index":2`, `"state":"DONE"`, `"state":"DONE"`} {
		as.handleReadLoopLine([]byte(`{"event":"step_update","step_update":{"step_type":"checkpoint",`+fields+`}}`), &usage)
	}
	if len(as.events) != 3 {
		t.Fatalf("want 2 distinct indices and 1 unindexed event, got %d", len(as.events))
	}
	for range 3 {
		if ev := <-as.events; ev.Type != core.EventCompact || ev.SessionID != "sid" {
			t.Fatal(ev)
		}
	}
}

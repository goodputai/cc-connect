package core

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

const historyRecoveryTestKey = "test:chat:commander"

func sendHistoryRecoveryTestMessage(e *Engine, p Platform, content string) {
	e.ReceiveMessage(p, &Message{
		Platform: "test", SessionKey: historyRecoveryTestKey, UserID: "commander", Content: content,
		ReplyCtx: tfContext{"chat", "", "root"},
	})
}

func TestHistoryRecoveryClearsFailedAttemptOutput(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		tools      bool
		freshText  bool
	}{
		{name: "quiet result only", mode: "quiet"},
		{name: "default result only", mode: "default", tools: true},
		{name: "quiet streamed result", mode: "quiet", freshText: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			e.SetDisplayConfig(DisplayCfg{Mode: tc.mode, ToolMessages: tc.tools, ToolMaxLen: 200})
			sendHistoryRecoveryTestMessage(e, p, "continue this operation")
			old := tfNext(t, a, "continue this operation").s
			old.events <- Event{Type: EventText, Content: "old unfinished output"}
			old.events <- Event{Type: EventToolUse, ToolName: "failed-attempt-tool", ToolInput: "step"}
			old.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}

			fresh := tfNext(t, a, "automatic handoff")
			if !strings.Contains(fresh.prompt, `Partial assistant output before the failure: "old unfinished output"`) {
				t.Fatalf("handoff lost failure context: %q", fresh.prompt)
			}
			if fresh.s == old {
				t.Fatal("recovery reused the rejected backend")
			}
			notice := len(p.getSent())
			const answer = "fresh backend completed the operation"
			if tc.freshText {
				fresh.s.events <- Event{Type: EventText, Content: answer}
			}
			fresh.s.finish(answer)
			qxIdle(t, e, historyRecoveryTestKey)

			sent := strings.Join(p.getSent()[notice:], "\n")
			if !strings.Contains(sent, answer) || strings.Contains(sent, "old unfinished output") {
				t.Errorf("recovered reply was lost or mixed with the failed text: %q", sent)
			}
			history := e.GetSessions().GetOrCreateActive(historyRecoveryTestKey).GetHistory(0)
			if len(history) != 2 || history[1].Role != "assistant" || history[1].Content != answer {
				t.Errorf("history contains failed-attempt output or missed the fresh response: %+v", history)
			}
		})
	}
}

type historyRecoveryStreamingPlatform struct {
	stubPlatformEngine
	cards chan *recordingStreamCard
}

func (p *historyRecoveryStreamingPlatform) CreateStreamingCard(context.Context, any) (StreamingCard, error) {
	card := &recordingStreamCard{}
	p.cards <- card
	return card, nil
}

func TestHistoryRecoveryReplacesFailedStreamingCard(t *testing.T) {
	p := &historyRecoveryStreamingPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, cards: make(chan *recordingStreamCard, 2)}
	a := &tfAgent{started: make(chan tfStart, 2)}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	t.Cleanup(func() { _ = e.Stop() })
	e.SetDisplayConfig(DisplayCfg{ToolMessages: true, ToolMaxLen: 200})

	sendHistoryRecoveryTestMessage(e, p, "stream recovery")
	old := tfNext(t, a, "stream recovery").s
	old.events <- Event{Type: EventText, Content: "old failed streaming text"}
	old.events <- Event{Type: EventToolUse, ToolName: "old-stream-tool"}
	old.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}
	fresh := tfNext(t, a, "automatic handoff").s
	fresh.finish("fresh streaming answer")
	qxIdle(t, e, historyRecoveryTestKey)

	var cards []*recordingStreamCard
	for len(p.cards) != 0 {
		cards = append(cards, <-p.cards)
	}
	if len(cards) != 2 {
		t.Fatalf("recovery opened %d streaming cards, want 2", len(cards))
	}
	if got := cards[0].finalContent(); !strings.Contains(got, e.i18n.T(MsgAgentHistoryRecovered)) {
		t.Errorf("failed card was not finalized with the recovery notice: %q", got)
	}
	if got := cards[1].finalContent(); !strings.Contains(got, "fresh streaming answer") ||
		strings.Contains(got, "old failed streaming text") || strings.Contains(got, "old-stream-tool") {
		t.Errorf("fresh card did not get an independent final response: %q", got)
	}
}

func TestHistoryRecoveryToolLimitPersistsFreshID(t *testing.T) {
	for _, queued := range []bool{false, true} {
		name := "recovered turn"
		if queued {
			name = "queued successor"
		}
		t.Run(name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			e.SetMaxToolStepsPerTurn(1)
			sendHistoryRecoveryTestMessage(e, p, "resume after rejection")
			old := tfNext(t, a, "resume after rejection").s
			old.events <- Event{Type: EventToolUse, ToolName: "first attempt tool"}
			old.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}
			fresh := tfNext(t, a, "automatic handoff").s

			if queued {
				sendHistoryRecoveryTestMessage(e, p, "queued next request")
				fresh.finish("first request recovered")
				next := tfNext(t, a, "queued next request").s
				if next != fresh {
					t.Fatal("queued successor did not use the recovered backend")
				}
				fresh.events <- Event{Type: EventToolUse, ToolName: "within budget"}
			}
			// Neither tool update carries an ID. The guard must use the
			// backend selected for this attempt and retain the turn budget.
			fresh.events <- Event{Type: EventToolUse, ToolName: "over budget"}
			qxIdle(t, e, historyRecoveryTestKey)
			if fresh.Alive() || !strings.Contains(strings.Join(p.getSent(), "\n"), e.i18n.Tf(MsgToolStepLimit, 1)) {
				t.Fatal("tool limit did not stop the recovered backend")
			}
			local := e.GetSessions().GetOrCreateActive(historyRecoveryTestKey).GetAgentSessionID()
			saved := NewSessionManager(e.sessions.storePath).GetOrCreateActive(historyRecoveryTestKey).GetAgentSessionID()
			if local != fresh.id || saved != fresh.id || saved == old.id {
				t.Fatalf("tool limit persisted rejected ID: live=%q disk=%q fresh=%q rejected=%q", local, saved, fresh.id, old.id)
			}
		})
	}
}

type historyRecoverySend struct {
	prompt, messageID string
	images            []ImageAttachment
	files             []FileAttachment
}

type historyRecoveryAttachmentSession struct {
	*tfSession
	sent chan historyRecoverySend
}

func (s *historyRecoveryAttachmentSession) Send(prompt, messageID string, images []ImageAttachment, files []FileAttachment) error {
	s.sent <- historyRecoverySend{prompt, messageID, images, files}
	return nil
}

func awaitHistoryRecoverySend(t *testing.T, s *historyRecoveryAttachmentSession) historyRecoverySend {
	t.Helper()
	select {
	case got := <-s.sent:
		return got
	case <-time.After(4 * time.Second):
		t.Fatal("backend did not receive an input")
		return historyRecoverySend{}
	}
}

func TestHistoryRecoveryForwardsAttachments(t *testing.T) {
	newBackend := func(id string) *historyRecoveryAttachmentSession {
		return &historyRecoveryAttachmentSession{tfSession: &tfSession{id: id, events: make(chan Event, 4)}, sent: make(chan historyRecoverySend, 1)}
	}
	old, fresh := newBackend("rejected"), newBackend("fresh")
	backends := []AgentSession{old, fresh}
	agent := &r6CompactAgent{start: func(_ string) (AgentSession, error) {
		if len(backends) == 0 {
			return nil, fmt.Errorf("unexpected extra backend start")
		}
		backend := backends[0]
		backends = backends[1:]
		return backend, nil
	}}
	p := &stubPlatformEngine{n: "test"}
	e := NewEngine("test", agent, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	t.Cleanup(func() { _ = e.Stop() })

	images := []ImageAttachment{{MimeType: "image/png", Data: []byte{0, 1, 255}, FileName: "diagram.png"}}
	files := []FileAttachment{{MimeType: "text/plain", Data: []byte("完整文件"), FileName: "note.txt"}}
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: historyRecoveryTestKey, Content: "inspect attachments",
		MessageID: "message", Images: images, Files: files, ReplyCtx: "ctx"})
	initial := awaitHistoryRecoverySend(t, old)
	old.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}
	retried := awaitHistoryRecoverySend(t, fresh)
	if !strings.Contains(retried.prompt, "inspect attachments") || retried.messageID != initial.messageID ||
		!reflect.DeepEqual(retried.images, images) || !reflect.DeepEqual(retried.files, files) {
		t.Errorf("handoff lost the message or attachment data: %+v", retried)
	}
	fresh.finish("attachments processed")
	qxIdle(t, e, historyRecoveryTestKey)
}

func TestHistoryRecoveryKeepsScheduledMute(t *testing.T) {
	for _, kind := range []string{"cron", "timer"} {
		t.Run(kind, func(t *testing.T) {
			e, p, a := qxEnv(t)
			sendHistoryRecoveryTestMessage(e, p, "seed the route")
			tfNext(t, a, "seed the route").s.finish("seeded")
			qxIdle(t, e, historyRecoveryTestKey)
			before := len(p.getSent())

			done := make(chan error, 1)
			go func() {
				if kind == "cron" {
					done <- e.ExecuteCronJob(&CronJob{ID: "recover", SessionKey: historyRecoveryTestKey, Prompt: "muted recover", SessionMode: "reuse", Mute: true})
				} else {
					done <- e.ExecuteTimerJob(&TimerJob{ID: "recover", SessionKey: historyRecoveryTestKey, Prompt: "muted recover", SessionMode: "reuse", Mute: true})
				}
			}()
			old := tfNext(t, a, "muted recover").s
			old.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}
			fresh := tfNext(t, a, "automatic handoff").s
			fresh.finish("muted recovered answer")
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("scheduled recovery did not finish")
			}
			if sent := p.getSent()[before:]; len(sent) != 0 {
				t.Errorf("muted recovery sent platform messages: %v", sent)
			}
		})
	}
}

func TestHistoryRecoveryKeepsQueueTurnReceipt(t *testing.T) {
	e, p, a := qxEnv(t)
	sendHistoryRecoveryTestMessage(e, p, "seed the queue route")
	tfNext(t, a, "seed the queue route").s.finish("seeded")
	qxIdle(t, e, historyRecoveryTestKey)
	logical := e.GetSessions().GetOrCreateActive(historyRecoveryTestKey)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	board := newQCEnv(t, t.TempDir())
	board.idle(qcProject, historyRecoveryTestKey)
	item := board.mustEnqueue("recover the queue order", func(req *queueEnqueueRequest) { req.SessionKey = historyRecoveryTestKey })
	reports := make(chan qxReport, 4)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{qcProject: e}}, ctx,
		func(_ context.Context, id, event string, body queueTurnReport) error {
			if code, err := board.c.report(id, event, body); code != http.StatusOK || err != nil {
				return fmt.Errorf("report %s %s: HTTP %d %v", id, event, code, err)
			}
			reports <- qxReport{id, event, body}
			return nil
		})
	x.halt = func(string) (bool, error) { return false, nil }
	board.c.startTurn = func(_ context.Context, _ string, req queueTurnRequest) (queueTurnReport, int, error) {
		return x.accept(req)
	}
	await := func(want string) queueTurnReport {
		t.Helper()
		select {
		case got := <-reports:
			if got.item != item || got.event != want {
				t.Fatalf("report = %+v, want %s for %s", got, want, item)
			}
			return got.body
		case <-time.After(5 * time.Second):
			t.Fatalf("missing %s report for %s", want, item)
			return queueTurnReport{}
		}
	}

	board.c.step(ctx)
	old := tfNext(t, a, "recover the queue order").s
	started := await("started")
	old.events <- Event{Type: EventError, Error: ErrAgentHistoryRejected}
	fresh := tfNext(t, a, "automatic handoff").s
	fresh.finish("fresh queue reply delivered")
	finished := await("finished")
	if finished.Status != queueReportDone || finished.Reason != "" || finished.TurnID != started.TurnID ||
		finished.Attempt != started.Attempt || finished.Tail != "fresh queue reply delivered" {
		t.Errorf("recovery changed the original queue turn: started=%+v finished=%+v", started, finished)
	}
	if got := board.c.lookup(item); got.Status != queueStatusDone || got.Result != queueResultDelivered {
		t.Errorf("queue item did not settle as delivered: %s/%s", got.Status, got.Result)
	}
	if e.GetSessions().GetOrCreateActive(historyRecoveryTestKey) != logical || old == fresh {
		t.Error("recovery did not preserve the logical session while replacing the native backend")
	}
	qxIdle(t, e, historyRecoveryTestKey)
	tfWait(t, func() bool { x.mu.Lock(); defer x.mu.Unlock(); return len(x.items) == 0 })
	if len(reports) != 0 {
		t.Error("recovery generated an extra queue report")
	}
}

func TestHistoryRecoveryTail(t *testing.T) {
	t.Run("Chinese rune boundary", func(t *testing.T) {
		text := strings.Repeat("中", historyRecoveryEntryBytes)
		got := recoveryTail(text)
		want := "… " + strings.Repeat("中", historyRecoveryEntryBytes/3)
		if got != want || !utf8.ValidString(got) {
			t.Fatalf("bad rune boundary: valid=%t bytes=%d, want %d", utf8.ValidString(got), len(got), len(want))
		}
	})
	t.Run("all continuation bytes in tail", func(t *testing.T) {
		if got := recoveryTail("prefix" + strings.Repeat("\x80\xBF", historyRecoveryEntryBytes)); got != "… " {
			t.Fatalf("bad continuation tail: %q", got)
		}
	})
	t.Run("empty", func(t *testing.T) {
		if got := recoveryTail(""); got != "" {
			t.Fatalf("empty tail = %q", got)
		}
	})
}

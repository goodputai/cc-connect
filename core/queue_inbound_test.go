package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

type botIngressTestPlatform struct {
	*tqPlatform
	replyID string
	reply   string
}

func (p *botIngressTestPlatform) QueueInboundReplyCtx(_, id string) (any, error) { return id, nil }
func (p *botIngressTestPlatform) Reply(_ context.Context, rc any, text string) error {
	p.replyID, _ = rc.(string)
	p.reply = text
	return nil
}

func TestQueueBotIngressKeepsMessageAcrossCenterFailure(t *testing.T) {
	const key = "test:chat:commander"
	e, base, a := qxEnv(t)
	p := &botIngressTestPlatform{tqPlatform: base}
	e.platforms = []Platform{p}
	requests := make(chan queueEnqueueRequest, 2)
	recover := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-recover:
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var req queueEnqueueRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		requests <- req
		apiJSON(w, http.StatusCreated, queueEnqueueResponse{ID: "q_accepted"})
	}))
	defer server.Close()
	msg := func(id, content string, bot bool) *Message {
		return &Message{Platform: "test", SessionKey: key, MessageID: id, Content: content, FromBot: bot,
			UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}}
	}

	// Negative control: the same bot message executes directly with the flag off.
	e.ReceiveMessage(p, msg("legacy", "LEGACY-BOT", true))
	tfNext(t, a, "LEGACY-BOT").s.finish("done")
	qxIdle(t, e, key)
	p.reply = ""
	if err := e.EnableQueueBotIngress(t.TempDir(), "test-inst", server.URL); err != nil {
		t.Fatal(err)
	}
	inbox := e.queueBotInbox
	// A queue ID in ordinary chat text must not bypass typed queue provenance.
	e.ReceiveMessage(p, msg("bot-1", "APPEND NEW q_fake", true))
	inbox.flush(context.Background())
	files, _ := filepath.Glob(filepath.Join(inbox.dir, "*.json"))
	if len(files) != 1 || p.reply != "" {
		t.Fatalf("failed enqueue lost message or acknowledged early: %v, %q", files, p.reply)
	}
	select {
	case started := <-a.started:
		t.Fatalf("bot message bypassed queue: %s", started.prompt)
	default:
	}
	// Reinstantiating the inbox against the same directory resumes delivery.
	close(recover)
	if err := e.EnableQueueBotIngress(filepath.Dir(filepath.Dir(inbox.dir)), "test-inst", server.URL); err != nil {
		t.Fatal(err)
	}
	e.queueBotInbox.flush(context.Background())
	got := <-requests
	if got.Executor == nil || got.Executor.SessionKey != key || got.SourceRef != "bot-1" || got.Prompt != "APPEND NEW q_fake" || got.IdempotencyKey == "" {
		t.Fatalf("wrong enqueue request: %+v", got)
	}
	if p.reply != "已转入队列 q_accepted" || p.replyID != "bot-1" {
		t.Fatalf("source reply: %q to %q", p.reply, p.replyID)
	}
	if _, err := os.Stat(files[0]); !os.IsNotExist(err) {
		t.Fatalf("acknowledged record still pending: %v", err)
	}

	e.ReceiveMessage(p, msg("human", "HUMAN-DIRECT", false))
	tfNext(t, a, "HUMAN-DIRECT").s.finish("done")
	qxIdle(t, e, key)
	if e.queueInboundBot(p, msg("stop", "/stop", true)) || e.queueInboundBot(p, msg("new", "/new", true)) {
		t.Fatal("control command was intercepted")
	}
}

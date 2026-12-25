package core

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// QueueInboundReplyContext reconstructs a reply to the original platform
// message even when the executor restarted while the center was unavailable.
type QueueInboundReplyContext interface {
	QueueInboundReplyCtx(sessionKey, messageID string) (any, error)
}

type queueInboundOrder struct {
	Platform  string              `json:"platform"`
	MessageID string              `json:"message_id"`
	Request   queueEnqueueRequest `json:"request"`
	QueueID   string              `json:"queue_id,omitempty"`
	Failure   string              `json:"failure,omitempty"`
}

type queueBotInbox struct {
	engine   *Engine
	instance string
	center   *queueRemote
	dir      string
	wake     chan struct{}
	mu       sync.Mutex
}

// EnableQueueBotIngress is called before the platforms start accepting messages.
func (e *Engine) EnableQueueBotIngress(dataDir, instance, centerURL string) error {
	center, err := newQueueRemote(QueuePeerConfig{URL: centerURL})
	if err != nil {
		return err
	}
	if instance == "" {
		return fmt.Errorf("queue bot ingress needs an executor instance")
	}
	dir := filepath.Join(dataDir, "queue-inbound", fmt.Sprintf("%x", sha256.Sum256([]byte(e.name))))
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	e.queueBotInbox = &queueBotInbox{engine: e, instance: instance, center: center, dir: dir, wake: make(chan struct{}, 1)}
	return nil
}

func queueControlMessage(content string) bool {
	fields := strings.Fields(content)
	if len(fields) == 0 || !strings.HasPrefix(fields[0], "/") {
		return false
	}
	return matchPrefix(strings.ToLower(strings.TrimPrefix(fields[0], "/")), builtinCommands) != ""
}

func (e *Engine) queueInboundBot(p Platform, msg *Message) bool {
	inbox := e.queueBotInbox
	if inbox == nil || !msg.FromBot || msg.queueItemID != "" || msg.Recalled || msg.IsPermissionResponse || queueControlMessage(msg.Content) {
		return false
	}
	if err := inbox.accept(msg); err != nil {
		slog.Error("queue inbound message not persisted", "message_id", msg.MessageID, "error", err)
		e.reply(p, msg.ReplyCtx, "队列暂时无法保存这条消息，请保留原消息以便核对。")
	}
	return true
}

func (q *queueBotInbox) accept(msg *Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if msg.MessageID == "" || msg.SessionKey == "" {
		return fmt.Errorf("platform message lacks a stable identity")
	}
	id := fmt.Sprintf("bot:%x", sha256.Sum256([]byte(msg.Platform+"\x00"+msg.SessionKey+"\x00"+msg.MessageID)))
	filename := filepath.Join(q.dir, strings.TrimPrefix(id, "bot:")+".json")
	for _, path := range []string{filename, q.failedPath(filename)} {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	prompt := strings.TrimSpace(strings.Join([]string{msg.ExtraContent, msg.Content}, "\n"))
	files := append([]FileAttachment(nil), msg.Files...)
	for _, img := range msg.Images {
		files = append(files, FileAttachment{MimeType: img.MimeType, FileName: img.FileName, Data: img.Data})
	}
	if msg.Audio != nil {
		files = append(files, FileAttachment{MimeType: msg.Audio.MimeType, Data: msg.Audio.Data})
	}
	if len(files) != 0 {
		paths := SaveFilesToDisk(q.dir, msg.MessageID, files)
		if len(paths) != len(files) {
			return fmt.Errorf("could not persist all platform attachments")
		}
		prompt += "\nAttachments: " + strings.Join(paths, "\n")
	}
	if prompt == "" {
		prompt = "处理这条飞书消息。"
	}
	title, _, _ := strings.Cut(prompt, "\n")
	titleRunes := []rune(title)
	title = string(titleRunes[:min(len(titleRunes), 100)])
	order := queueInboundOrder{Platform: msg.Platform, MessageID: msg.MessageID, Request: queueEnqueueRequest{
		IdempotencyKey: id, Executor: &queueSource{Instance: q.instance, Project: q.engine.name, SessionKey: msg.SessionKey},
		Prompt: prompt, Title: title, Line: msg.ChatName, Board: &queueBoard{Name: "A"}, Owner: q.engine.name,
		RegisteredBy: msg.UserName, SourceRef: msg.MessageID,
	}}
	if err := writeQueueInbound(filename, order); err != nil {
		return err
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

func writeQueueInbound(path string, order queueInboundOrder) error {
	data, err := json.Marshal(order)
	if err != nil {
		return err
	}
	return queueWriteAtomic(path, data)
}

func (q *queueBotInbox) run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		q.flush(ctx)
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		case <-ticker.C:
		}
	}
}

func (q *queueBotInbox) flush(ctx context.Context) {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		slog.Error("queue inbound spool unavailable", "error", err)
		return
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if err := q.deliver(ctx, filepath.Join(q.dir, entry.Name())); err != nil {
			slog.Debug("queue inbound waiting for retry", "file", entry.Name(), "error", err)
		}
	}
}

func (q *queueBotInbox) deliver(ctx context.Context, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var order queueInboundOrder
	if err := json.Unmarshal(data, &order); err != nil {
		return err
	}
	if order.Request.Executor == nil {
		return fmt.Errorf("queue inbound order lacks executor")
	}
	key := order.Request.Executor.SessionKey
	if order.QueueID == "" && order.Failure == "" {
		// An accepted platform message can be the first activity in this lane.
		// Publish its session in /x/sessions before asking the center to enqueue.
		_, manager := q.engine.sessionContextForKey(key)
		manager.GetOrCreateActive(key)
		res, err := q.center.postJSON(ctx, "/v1/queue/items", order.Request)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		switch {
		case res.StatusCode == http.StatusOK || res.StatusCode == http.StatusCreated:
			var reply queueEnqueueResponse
			if err := json.NewDecoder(res.Body).Decode(&reply); err != nil {
				return err
			}
			if !validQueueItemID(reply.ID) {
				return fmt.Errorf("center returned no queue item ID")
			}
			order.QueueID = reply.ID
		case res.StatusCode >= 400 && res.StatusCode < 500 &&
			res.StatusCode != http.StatusRequestTimeout && res.StatusCode != http.StatusTooManyRequests:
			payload, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
			reason := strings.TrimSpace(string(payload))
			var rejection struct{ Error string }
			if json.Unmarshal(payload, &rejection) == nil {
				reason = strings.TrimSpace(rejection.Error)
			}
			if reason == "" {
				reason = http.StatusText(res.StatusCode)
			}
			order.Failure = fmt.Sprintf("HTTP %d %s", res.StatusCode, reason)
		default:
			return fmt.Errorf("center enqueue HTTP %d", res.StatusCode)
		}
		if err := writeQueueInbound(path, order); err != nil {
			return err
		}
	}
	text := "已转入队列 " + order.QueueID
	if order.Failure != "" {
		text = "队列拒绝接收这条消息：" + order.Failure
	}
	for _, p := range q.engine.platforms {
		if p.Name() != order.Platform {
			continue
		}
		reconstructor, ok := p.(QueueInboundReplyContext)
		if !ok {
			return fmt.Errorf("platform cannot reconstruct source reply")
		}
		replyCtx, err := reconstructor.QueueInboundReplyCtx(key, order.MessageID)
		if err != nil {
			return err
		}
		if err := p.Reply(ctx, replyCtx, text); err != nil {
			return err
		}
		if order.Failure == "" {
			return os.Remove(path)
		}
		failed := q.failedPath(path)
		if err := os.MkdirAll(filepath.Dir(failed), 0700); err != nil {
			return err
		}
		if err := os.Rename(path, failed); err != nil {
			return err
		}
		slog.Warn("queue inbound order permanently rejected", "message_id", order.MessageID, "file", failed, "reason", order.Failure)
		return nil
	}
	return fmt.Errorf("queue inbound source platform unavailable")
}

func (q *queueBotInbox) failedPath(path string) string {
	return filepath.Join(q.dir, "failed", filepath.Base(path))
}

package core

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

type interruptedTurn struct {
	SessionKey string    `json:"session_key"`
	StartedAt  time.Time `json:"started_at"`
}

func (e *Engine) restartNoticeDir() string {
	return filepath.Join(e.dataDir, "turn-restart-notices", fmt.Sprintf("%x", sha256.Sum256([]byte(e.name))))
}

func (e *Engine) recordInterruptibleTurn(key string, now time.Time) string {
	if e.dataDir == "" || key == "" {
		return ""
	}
	record := interruptedTurn{SessionKey: key, StartedAt: now}
	data, err := json.Marshal(record)
	path := filepath.Join(e.restartNoticeDir(), fmt.Sprintf("%x.json", sha256.Sum256(data)))
	if err == nil {
		err = queueWriteAtomic(path, data)
	}
	if err != nil {
		slog.Warn("turn restart notice marker not saved", "session_key", key, "error", err)
		return ""
	}
	return path
}

func removeInterruptibleTurn(path string) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("turn restart notice marker not removed", "path", path, "error", err)
	}
}

func (e *Engine) sendRestartNotice(ctx context.Context, key, text string) error {
	_, platform, replyCtx, err := e.resolveOutboundSessionTarget(key, false)
	if err != nil {
		return err
	}
	return platform.Send(ctx, replyCtx, text)
}

func (e *Engine) notifyInterruptedTurns() {
	if e.dataDir == "" {
		return
	}
	dir := e.restartNoticeDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("turn restart notice markers not read", "error", err)
		}
		return
	}

	pending := make(map[string]interruptedTurn)
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		var record interruptedTurn
		data, err := os.ReadFile(path)
		if err == nil {
			err = json.Unmarshal(data, &record)
		}
		if err != nil {
			slog.Warn("turn restart notice marker not read", "path", path, "error", err)
			continue
		}
		if record.SessionKey != "" && !record.StartedAt.IsZero() && record.StartedAt.Before(processStartedAt) {
			pending[path] = record
		}
	}
	for len(pending) != 0 && e.ctx.Err() == nil {
		for path, record := range pending {
			ctx, cancel := context.WithTimeout(e.ctx, queueHTTPTimeout)
			err := e.sendRestartNotice(ctx, record.SessionKey, "【回合通知】上一个回合被重启打断。")
			cancel()
			if err != nil {
				slog.Warn("turn restart notice pending", "session_key", record.SessionKey, "error", err)
				continue
			}
			removeInterruptibleTurn(path)
			delete(pending, path)
		}
		if len(pending) == 0 {
			return
		}
		timer := time.NewTimer(30 * time.Second)
		select {
		case <-e.ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

package core

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type failureCardPlatform struct {
	stubPlatformEngine
	recordingStreamCard
	attempts int
	fail     bool
}

func (p *failureCardPlatform) CreateStreamingCard(context.Context, any) (StreamingCard, error) {
	return p, nil
}
func (p *failureCardPlatform) Finalize(ctx context.Context, body string) error {
	p.attempts++
	if p.fail {
		return errors.New("renderer unavailable")
	}
	return p.recordingStreamCard.Finalize(ctx, body)
}

func TestTerminalErrorFinalizesCardOrFallsBackOnce(t *testing.T) {
	for _, fail := range []bool{false, true} {
		var log bytes.Buffer
		old := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
		p := &failureCardPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, fail: fail}
		e := NewEngine("test", &stubAgent{}, []Platform{p}, "", LangEnglish)
		key := "test:card"
		session := e.sessions.GetOrCreateActive(key)
		as := newControllableSession("card")
		state := &interactiveState{agentSession: as, platform: p, replyCtx: "original"}
		e.interactiveStates[key] = state
		as.events <- Event{Type: EventText, Content: "unfinished-content"}
		as.events <- Event{Type: EventError, Error: ErrTurnFailedWithoutDetails, Done: true}
		e.processInteractiveEvents(state, session, e.sessions, key, "original", time.Now(), nil, nil, state.replyCtx)
		e.Stop()
		slog.SetDefault(old)
		wantLogs := 0
		if fail {
			wantLogs = 1
		}
		if strings.Count(log.String(), "failed to finalize turn error card") != wantLogs || strings.Contains(log.String(), "renderer unavailable") {
			t.Errorf("missing or unredacted fallback warning: %s", log.String())
		}
		got := strings.Join(p.getSent(), "\n")
		want := e.i18n.T(MsgTurnFailedNoDetails)
		if p.attempts != 1 || p.finalized() == fail || strings.Contains(p.finalContent(), "unfinished-content") || strings.Count(p.finalContent()+got, want) != 1 {
			t.Fatalf("fail=%v finalized=%v card=%q sent=%s", fail, p.finalized(), p.finalContent(), got)
		}
	}
}

package core

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestQueueExecutorRejectsEmptyFinalReply(t *testing.T) {
	for _, tc := range []struct {
		name, reply, streamed, wantStatus, wantReason, wantTail string
		agentErr                                                error
		exits                                                   bool
	}{
		{name: "empty", wantStatus: queueReportFailed, wantReason: "empty_response"},
		{name: "whitespace", reply: " \t\r\n　", wantStatus: queueReportFailed, wantReason: "empty_response"},
		{name: "placeholder", reply: " (empty response)\n", wantStatus: queueReportFailed, wantReason: "empty_response"},
		{name: "translated placeholder", reply: "(空响应)", wantStatus: queueReportFailed, wantReason: "empty_response"},
		{name: "silent placeholder", reply: "NO_REPLY", wantStatus: queueReportFailed, wantReason: "empty_response"},
		{name: "substantive reply", reply: "The marker (empty response) is fixed", wantStatus: queueReportDone},
		{name: "streamed reply", streamed: "Reported from streamed text", wantStatus: queueReportDone, wantTail: "Reported from streamed text"},
		{name: "quota error", agentErr: errors.New("agent quota exhausted"), wantStatus: queueReportFailed, wantReason: "agent_error", wantTail: "agent quota exhausted"},
		{name: "process exits", exits: true, wantStatus: queueReportFailed, wantReason: "agent_process_exited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			const key = "test:chat:commander"
			e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
			tfNext(t, a, "MAIN").s.finish("main ready")
			qxIdle(t, e, key)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			reports := make(chan qxReport, 2)
			x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx,
				func(_ context.Context, item, event string, body queueTurnReport) error {
					reports <- qxReport{item, event, body}
					return nil
				})
			x.halt = func(string) (bool, error) { return false, nil }
			req := queueTurnRequest{ItemID: "q_empty", Project: "test", SessionKey: key, Prompt: "queued request"}
			start, status, err := x.accept(req)
			if status != http.StatusAccepted || err != nil {
				t.Fatalf("accept: HTTP %d %v", status, err)
			}
			session := tfNext(t, a, req.Prompt).s
			switch {
			case tc.exits:
				_ = session.Close()
			case tc.agentErr != nil:
				session.events <- Event{Type: EventError, Error: tc.agentErr}
			default:
				if tc.streamed != "" {
					session.events <- Event{Type: EventText, Content: tc.streamed}
				}
				session.finish(tc.reply)
			}
			for _, event := range []string{"started", "finished"} {
				select {
				case report := <-reports:
					if report.event != event || report.item != req.ItemID || report.body.TurnID != start.TurnID {
						t.Fatalf("wrong report for %s: %+v", event, report)
					}
					if event == "finished" && (report.body.Status != tc.wantStatus || report.body.Reason != tc.wantReason ||
						(tc.wantTail != "" && report.body.Tail != tc.wantTail)) {
						t.Errorf("finished report = status %q, reason %q, tail %q; want %s / %s", report.body.Status,
							report.body.Reason, report.body.Tail, tc.wantStatus, tc.wantReason)
					}
				case <-ctx.Done():
					t.Fatalf("no queue %s report: %v", event, ctx.Err())
				}
			}
			qxIdle(t, e, key)
			tfWait(t, func() bool { x.mu.Lock(); defer x.mu.Unlock(); return len(x.items) == 0 })
		})
	}
}

func TestQueueCenterRejectsLegacyEmptyCompletion(t *testing.T) {
	for _, tc := range []struct {
		name, tail, reason string
	}{
		{name: "omitted tail"},
		{name: "whitespace", tail: " \t\n　"},
		{name: "english placeholder", tail: "(empty response)", reason: "delivery_unconfirmed"},
		{name: "chinese placeholder", tail: "(空响应)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			e := newQCEnv(t, dir)
			id := e.mustEnqueue("original", withSourceNoWake, func(r *queueEnqueueRequest) { r.Line, r.Batch = "same", "batch" })
			sibling := e.mustEnqueue("sibling", func(r *queueEnqueueRequest) { r.Line, r.Batch = "same", "batch" })
			e.c.step(context.Background())
			before := e.c.lookup(id)
			report := queueTurnReport{Status: queueReportDone, Tail: tc.tail, Reason: tc.reason,
				TurnID: before.TurnID, Attempt: before.Attempt,
				QueueReceipt: &queueTurnReceipt{Items: []queueTurnAction{{ID: sibling, Action: "done", Reason: "sibling proof"}}},
			}
			for range 2 {
				if code, err := e.c.report(id, "finished", report); code != http.StatusOK || err != nil {
					t.Fatalf("report HTTP %d %v", code, err)
				}
			}
			after := newQCEnv(t, dir)
			item := after.c.lookup(id)
			wantReason := "empty_response"
			if tc.reason != "" {
				wantReason += ": " + tc.reason
			}
			if item.Status != queueStatusQueued || item.Result != "" || item.Executor != nil ||
				item.LastError != wantReason || item.FinishedAt != nil {
				t.Fatalf("empty reply settled as %s/%s, last_error=%q, assigned=%t; want failed pending",
					item.Status, item.Result, item.LastError, item.Executor != nil)
			}
			if after.status(sibling) != queueStatusQueued {
				t.Fatal("an empty report settled a sibling order")
			}
			wakes := after.completions()
			if len(wakes) != 1 || !strings.Contains(wakes[0].Prompt, wantReason) || strings.Contains(wakes[0].Prompt, "完成 / 交付") {
				t.Fatalf("issuer did not get exactly one failure receipt: %+v", wakes)
			}
		})
	}
}

func TestQueueLateEmptyReplyDoesNotPromoteLostFinish(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("late", withSourceNoWake)
	e.c.step(ctx)
	start := e.c.lookup(id)
	e.idle(qcProject, qcKey)
	e.advance(time.Second)
	e.c.step(ctx)
	lost := e.c.lookup(id)
	if lost.Status != queueStatusQueued || !strings.HasPrefix(lost.LastError, "lost-finish") {
		t.Fatalf("expected lost finish, got %s / %s", lost.Status, lost.LastError)
	}
	report := queueTurnReport{Status: queueReportDone, Attempt: start.Attempt, TurnID: start.TurnID, Tail: "(empty response)"}
	if code, err := e.c.report(id, "finished", report); code != http.StatusOK || err != nil {
		t.Fatalf("report HTTP %d %v", code, err)
	}
	after := e.c.lookup(id)
	if after.Status != queueStatusQueued || after.Result != "" || after.Revision != lost.Revision {
		t.Fatalf("late empty reply settled as %s/%s, error=%q", after.Status, after.Result, after.LastError)
	}
}

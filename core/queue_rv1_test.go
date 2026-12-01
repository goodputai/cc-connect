package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueDirectStallStopsOnlyForDispatchableOrder(t *testing.T) {
	for _, tc := range []string{"retry-held", "unfinished-dependency"} {
		t.Run(tc, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			e.c.stallAfter, e.c.stopAfter = time.Second, 2*time.Second
			var id string
			if tc == "retry-held" {
				id = e.mustEnqueue("held")
				waiting := e.c.lookup(id)
				waiting.RetryHeld = true
				e.c.mu.Lock()
				err := e.c.commitLocked("fixture retry held", waiting)
				e.c.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			} else {
				dep := e.mustEnqueue("dependency", func(r *queueEnqueueRequest) {
					r.Instance, r.Project, r.SessionKey, r.Title = "", "", "", "unassigned dependency"
				})
				id = e.mustEnqueue("waiting", func(r *queueEnqueueRequest) { r.WaitsOn = &queueWaits{IDs: []string{dep}} })
			}
			start := e.clock
			e.rows[qcProject+"\x00"+qcKey] = queueSession{
				Project: qcProject, SessionKey: qcKey, State: "busy", TurnStartedAt: &start, LastEventAt: &start,
			}
			var stops int
			e.c.stopSession = func(context.Context, string, queueSessionStopRequest) error { stops++; return nil }
			e.advance(3 * time.Second)
			e.c.step(context.Background())
			if stops != 0 || e.status(id) != queueStatusQueued {
				t.Fatalf("order cannot dispatch, but the human turn received %d stop requests", stops)
			}
		})
	}
}

func TestQueueReceiptRejectedKeepsCurrentCompletion(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("primary", withSourceNoWake, func(r *queueEnqueueRequest) { r.Line, r.Batch = "A", "b" })
	peer := e.mustEnqueue("outside", func(r *queueEnqueueRequest) { r.Line, r.Batch, r.NewSession = "B", "b", true })
	e.c.step(context.Background())
	if _, err := e.c.report(id, "finished", queueTurnReport{
		Status: queueReportDone, Tail: "finished primary",
		QueueReceipt: &queueTurnReceipt{Items: []queueTurnAction{{ID: peer, Action: "done", Reason: "requires a new session"}}},
	}); err != nil {
		t.Fatal(err)
	}
	got := e.c.lookup(id)
	notes := false
	for _, event := range got.History {
		notes = notes || strings.Contains(event.Note, "queue receipt rejected")
	}
	if got.Status != queueStatusDone || got.Result != queueResultDelivered || !notes ||
		e.status(peer) != queueStatusQueued || len(e.completions()) != 0 {
		t.Fatalf("rejection changed completion or sibling: state=%s result=%s note=%t peer=%s wakes=%d",
			got.Status, got.Result, notes, e.status(peer), len(e.completions()))
	}
}

func TestQueueReceiptSelfDoneWithoutLineOrBatch(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("primary")
	e.c.step(context.Background())
	if _, err := e.c.report(id, "finished", queueTurnReport{
		Status:       queueReportDone,
		Tail:         "current turn finished",
		QueueReceipt: &queueTurnReceipt{Items: []queueTurnAction{{ID: id, Action: "done", Reason: "finished original order"}}},
	}); err != nil {
		t.Fatal(err)
	}
	got := e.c.lookup(id)
	if got.Status != queueStatusDone || got.Result != queueResultDelivered {
		t.Fatalf("self-done rejected: %s/%s", got.Status, got.Result)
	}
	for _, event := range got.History {
		if strings.Contains(event.Note, "queue receipt rejected") {
			t.Fatalf("self-done receipt did not validate: %s", event.Note)
		}
	}
}

func TestQueueBriefCountsOnlyNumberedAppends(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("next UP")
	peer := e.mustEnqueue("legacy-appends")
	legacy := e.c.lookup(peer)
	legacy.Steers = []queueSteerRecord{{State: queueSteerInjected}}
	e.c.mu.Lock()
	err := e.c.commitLocked("fixture legacy steer", legacy)
	e.c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	e.c.step(context.Background())
	got := e.c.lookup(id).DispatchQueue
	if len(got) != 1 || got[0].ID != peer || got[0].Appends != 0 {
		t.Fatalf("brief disagrees with numbered append validation: %+v", got)
	}
}

func TestQueueBotIngressArchivesPermanent4xxAndRetries429(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusConflict, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			e, base, _ := qxEnv(t)
			p := &botIngressTestPlatform{tqPlatform: base}
			e.platforms = []Platform{p}
			var calls atomic.Int32
			center := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				queueHTTPError(w, status, errors.New("center test policy"))
			}))
			defer center.Close()
			if err := e.EnableQueueBotIngress(t.TempDir(), "test-inst", center.URL); err != nil {
				t.Fatal(err)
			}
			inbox := e.queueBotInbox
			msg := &Message{Platform: "test", SessionKey: "test:chat:commander", MessageID: "rv1-inbound",
				Content: "bot message", FromBot: true}
			if err := inbox.accept(msg); err != nil {
				t.Fatal(err)
			}
			inbox.flush(context.Background())
			inbox.flush(context.Background())
			if err := inbox.accept(msg); err != nil {
				t.Fatal(err)
			}
			active, _ := filepath.Glob(filepath.Join(inbox.dir, "*.json"))
			failed, _ := filepath.Glob(filepath.Join(inbox.dir, "failed", "*.json"))
			if status == http.StatusTooManyRequests {
				if calls.Load() != 2 || len(active) != 1 || len(failed) != 0 || p.reply != "" {
					t.Fatalf("429 must remain queued: calls=%d active=%v failed=%v reply=%q", calls.Load(), active, failed, p.reply)
				}
			} else if calls.Load() != 1 || len(active) != 0 || len(failed) != 1 ||
				p.replyID != msg.MessageID || !strings.Contains(p.reply, fmt.Sprintf("HTTP %d center test policy", status)) {
				t.Fatalf("permanent rejection was retried or lost: calls=%d active=%v failed=%v reply=%q", calls.Load(), active, failed, p.reply)
			}
		})
	}
}

func TestQueueTakeoverRequiresExistingSameLaneOrder(t *testing.T) {
	for _, tc := range []string{"missing", "other lane"} {
		t.Run(tc, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			id := e.mustEnqueue("order")
			by := "q_absent"
			want := http.StatusNotFound
			if tc == "other lane" {
				e.idle(qcProject, "test:other:owner")
				by = e.mustEnqueue("different", func(r *queueEnqueueRequest) { r.SessionKey = "test:other:owner" })
				want = http.StatusConflict
			}
			req := queueAppendMatch{queueSteerRequest: queueSteerRequest{
				Key: "takeover", Kind: queueAppendTakeover, SupersededBy: by, Source: w6Source(), Prompt: tc,
			}}
			_, got, _ := e.c.appendOrder(context.Background(), id, req)
			if got != want || e.status(id) != queueStatusQueued {
				t.Fatalf("invalid successor %s accepted: HTTP %d, state %s", by, got, e.status(id))
			}
		})
	}
}

func TestQueueTakeoverStopConflictsAreBoundedAndWakeSource(t *testing.T) {
	dir := t.TempDir()
	e := newQCEnv(t, dir)
	ctx := context.Background()
	id := e.mustEnqueue("old", withSourceNoWake)
	by := e.mustEnqueue("newer")
	e.c.step(ctx)
	turn := e.c.lookup(id)
	row := e.rows[qcProject+"\x00"+qcKey]
	row.TurnID = turn.TurnID
	e.rows[qcProject+"\x00"+qcKey] = row

	var calls int
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		calls++
		if !req.Takeover || req.Attempt != turn.Attempt || req.TurnID != turn.TurnID {
			t.Fatalf("wrong stop request: %+v", req)
		}
		return errQueueTurnChanged // executor HTTP 409
	}
	req := queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: "handoff", Kind: queueAppendTakeover, SupersededBy: by, Source: w6Source(), Prompt: "handed off",
	}}
	if _, _, err := e.c.appendOrder(ctx, id, req); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		e.c.step(ctx)
	}
	alerts := 0
	for _, item := range e.c.items {
		if item.Kind == queueKindCompletion && item.SessionKey == qcSrcKey && strings.Contains(item.Prompt, "已达重试上限") {
			alerts++
		}
	}
	if calls != 3 || alerts != 1 || e.status(id) != queueStatusCancelled {
		t.Fatalf("expected three conflicts, one alert, and terminal order: calls=%d alerts=%d state=%s", calls, alerts, e.status(id))
	}

	after := newQCEnv(t, dir)
	after.rows[qcProject+"\x00"+qcKey] = row
	after.c.stopTurn = e.c.stopTurn
	after.c.step(ctx)
	if calls != 3 {
		t.Fatalf("center restart cleared the retry cap: calls=%d", calls)
	}
}

func TestQueueReceiptRejectedDuringAppendContinuationDoesNotWake(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("primary", withSourceNoWake, func(r *queueEnqueueRequest) { r.Line, r.Batch = "A", "b" })
	peer := e.mustEnqueue("outside", func(r *queueEnqueueRequest) { r.Line, r.Batch, r.NewSession = "B", "b", true })
	e.c.step(ctx)
	if _, _, err := e.c.appendOrder(ctx, id, queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: "unread", Prompt: "another instruction", Source: w6Source(),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.c.report(id, "finished", queueTurnReport{
		Status:       queueReportDone,
		Tail:         "current turn finished",
		QueueReceipt: &queueTurnReceipt{Items: []queueTurnAction{{ID: peer, Action: "done", Reason: "requires a new session"}}},
	}); err != nil {
		t.Fatal(err)
	}
	got := e.c.lookup(id)
	notes := false
	for _, entry := range got.History {
		notes = notes || strings.Contains(entry.Note, "queue receipt rejected")
	}
	if got.Status != queueStatusQueued || got.RetryHeld || !notes || e.status(peer) != queueStatusQueued || len(e.completions()) != 0 {
		t.Fatalf("invalid sibling receipt interrupted continuation: state=%s held=%t note=%t peer=%s wakes=%d",
			got.Status, got.RetryHeld, notes, e.status(peer), len(e.completions()))
	}
}

func TestQueueBotIngressChecksLiveSessionOnSnapshotMiss(t *testing.T) {
	const coldKey = "test:cold:owner"
	for _, tc := range []struct {
		name      string
		key       string
		found     bool
		err       error
		want      int
		wantProbe bool
	}{
		{"live session found", "bot:found", true, nil, http.StatusCreated, true},
		{"live session absent", "bot:missing", false, nil, http.StatusNotFound, true},
		{"executor network failure", "bot:unreachable", false, errors.New("executor transport unavailable"), http.StatusServiceUnavailable, true},
		{"ordinary order uses snapshot", "manual", true, nil, http.StatusNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			probes := 0
			e.c.probeInboundTarget = func(target *queueSource) (bool, error) {
				probes++
				if target.Instance != qcLocal || target.Project != qcProject || target.SessionKey != coldKey {
					t.Fatalf("wrong live probe target: %+v", target)
				}
				return tc.found, tc.err
			}
			body, err := json.Marshal(queueEnqueueRequest{
				IdempotencyKey: tc.key, Instance: qcLocal, Project: qcProject,
				SessionKey: coldKey, Prompt: "first message in a cold session",
			})
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			e.c.register(mux)
			post := func() *httptest.ResponseRecorder {
				result := httptest.NewRecorder()
				mux.ServeHTTP(result, httptest.NewRequest(http.MethodPost, "/v1/queue/items", strings.NewReader(string(body))))
				return result
			}
			result := post()
			if result.Code != tc.want {
				t.Fatalf("cold session enqueue HTTP %d, want %d: %s", result.Code, tc.want, result.Body)
			}
			if tc.want == http.StatusCreated {
				var created queueEnqueueResponse
				if err := json.Unmarshal(result.Body.Bytes(), &created); err != nil || !validQueueItemID(created.ID) {
					t.Fatalf("invalid new item response: %s (decode error %v)", result.Body, err)
				}
				retry := post()
				var duplicate queueEnqueueResponse
				if err := json.Unmarshal(retry.Body.Bytes(), &duplicate); err != nil || retry.Code != http.StatusOK || duplicate.ID != created.ID {
					t.Fatalf("retry returned HTTP %d with %s (decode error %v)", retry.Code, retry.Body, err)
				}
			}
			if (tc.wantProbe && probes != 1) || (!tc.wantProbe && probes != 0) {
				t.Fatalf("live session probes = %d, want one probe = %t", probes, tc.wantProbe)
			}
		})
	}
}

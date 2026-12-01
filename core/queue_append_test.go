package core

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func w6Source() *queueSource {
	return &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcSrcKey}
}

func TestQueueAppendWhileTurnFinishesContinuesOriginal(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("task")
	e.c.step(ctx)
	first := e.c.lookup(id)
	e.c.steerTurn = func(_ context.Context, _ string, req queueSteerTurnRequest) (int, error) {
		if req.TurnID != first.TurnID || !strings.Contains(req.Prompt, "追加 #1") {
			t.Fatalf("wrong injection: %+v", req)
		}
		e.finish(id, queueReportDone, "old reply won the race")
		return http.StatusConflict, errQueueNotRunning
	}
	m := queueAppendMatch{queueSteerRequest: queueSteerRequest{Key: "late", Prompt: "new instructions", Source: w6Source()}}
	rec, status, err := e.c.appendOrder(ctx, id, m)
	if err != nil || status != http.StatusOK || rec.Number != 1 || e.status(id) != queueStatusQueued {
		t.Fatalf("append outcome %d %v %+v, state %s", status, err, rec, e.status(id))
	}
	e.c.step(ctx)
	second := e.c.lookup(id)
	if len(e.sent) != 2 || e.sent[1].ItemID != id || e.sent[1].Attempt == first.Attempt ||
		!strings.Contains(e.sent[1].DispatchPrompt, "new instructions") || !strings.Contains(e.sent[1].DispatchPrompt, first.Prompt) {
		t.Fatalf("continuation was lost: %+v", e.sent)
	}
	body := queueTurnReport{Status: queueReportDone, Attempt: second.Attempt, Tail: "完成追加",
		QueueReceipt: parseQueueReceipt("完成\n【队列处理】{\"read_through\":1}")}
	if _, err := e.c.report(id, "finished", body); err != nil {
		t.Fatal(err)
	}
	if item := e.c.lookup(id); item.Status != queueStatusDone || item.ReadThrough != 1 {
		t.Fatalf("append not acknowledged: %+v", item)
	}
}

func TestQueueAppendPendingReplacementAndTerminal(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("task")
	req := queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: "replace", Prompt: "use target B", Kind: queueAppendReplace, Replaces: []string{"step 2"}, Source: w6Source(),
	}}
	first, code, err := e.c.appendOrder(ctx, id, req)
	second, _, _ := e.c.appendOrder(ctx, id, req)
	if err != nil || code != http.StatusOK || first.Number != 1 || second.Number != 1 || len(e.c.lookup(id).Steers) != 1 {
		t.Fatalf("append was not idempotent: %d %v %+v %+v", code, err, first, second)
	}
	e.c.step(ctx)
	if !strings.Contains(e.sent[0].DispatchPrompt, "替换原令这些条款：step 2") || !strings.Contains(e.sent[0].DispatchPrompt, "use target B") {
		t.Fatalf("pending replacement not delivered: %s", e.sent[0].DispatchPrompt)
	}
	e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Tail: "完成并附逐条记录", QueueReceipt: &queueTurnReceipt{ReadThrough: 1}})
	req.Key = "new"
	if _, code, _ := e.c.appendOrder(ctx, id, req); code != http.StatusConflict {
		t.Fatalf("terminal append: HTTP %d", code)
	}
}

func TestQueueReceiptMergeAndSupersedeAreAtomicAndLineScoped(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	queuedOrder := func(line, batch, source string) func(*queueEnqueueRequest) {
		return func(r *queueEnqueueRequest) {
			r.Line, r.Batch = line, batch
			r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: source}
		}
	}
	const mergeSource, oldSource = "fixture:merge:source", "fixture:old:source"
	head := e.mustEnqueue("head", queuedOrder("dag-master", "patrol", qcSrcKey))
	merge := e.mustEnqueue("merge", queuedOrder("line A", "batch A", mergeSource),
		func(r *queueEnqueueRequest) { r.Prompt = strings.Repeat("测", 200) })
	old := e.mustEnqueue("old", queuedOrder("line B", "batch B", oldSource))
	newer := e.mustEnqueue("new", queuedOrder("line B", "batch C", oldSource))
	external := e.mustEnqueue("external", queuedOrder("line C", "batch D", qcSrcKey))
	fresh := e.mustEnqueue("new session", func(r *queueEnqueueRequest) { r.NewSession = true })
	appendQueueTestOrder(t, e, merge, "cross-line work update")
	e.c.step(ctx)
	it := e.c.lookup(head)
	if len(it.DispatchQueue) != 5 || utf8.RuneCountInString(it.DispatchQueue[0].Summary) != 120 {
		t.Fatalf("incorrect lane snapshot: %+v", it.DispatchQueue)
	}
	confirm := queueTurnAction{ID: merge, Action: "done", Reason: "verified result", ReadThrough: 1}
	for _, tc := range []struct {
		name    string
		action  queueTurnAction
		message string
	}{
		{"cross-line superseded", queueTurnAction{ID: old, Action: "superseded", By: external, Reason: "wrong line"}, "later order from the same line"},
		{"new session done", queueTurnAction{ID: fresh, Action: "done", Reason: "requires new session"}, "needs to run in this session"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.c.mu.Lock()
			_, err := e.c.applyQueueReceiptLocked(it, it.clone(), queueTurnReceipt{Items: []queueTurnAction{confirm, tc.action}})
			e.c.mu.Unlock()
			if err == nil || !strings.Contains(err.Error(), tc.message) || e.status(merge) != queueStatusQueued ||
				e.status(tc.action.ID) != queueStatusQueued || len(e.completions()) != 0 {
				t.Fatalf("invalid outcome must reject the whole receipt: %v", err)
			}
		})
	}
	receipt := &queueTurnReceipt{Items: []queueTurnAction{confirm,
		{ID: old, Action: "superseded", By: newer, Reason: "later instructions replace work"},
		{ID: external, Action: "done", Reason: "verified second cross-line result"}}}
	if _, err := e.c.report(head, "finished", queueTurnReport{Status: queueReportDone, Tail: "完成并附逐条记录", QueueReceipt: receipt}); err != nil {
		t.Fatal(err)
	}
	if e.status(merge) != queueStatusDone || e.status(old) != queueStatusCancelled ||
		e.c.lookup(old).SupersededBy != newer || e.status(external) != queueStatusDone ||
		e.c.lookup(merge).ReadThrough != 1 ||
		e.status(newer) != queueStatusQueued || e.status(fresh) != queueStatusQueued {
		t.Fatalf("cross-line done and same-line superseded were not applied: head history %+v", e.c.lookup(head).History)
	}
	wakes := e.completions()
	got := make(map[string]string, len(wakes))
	for _, wake := range wakes {
		got[wake.SessionKey] = wake.Prompt
	}
	if len(wakes) != 3 || !strings.Contains(got[mergeSource], "令 "+merge) || !strings.Contains(got[oldSource], "令 "+old) ||
		!strings.Contains(got[qcSrcKey], "令 "+external) {
		t.Fatalf("expected one wake per named order and no extra wake: %+v", got)
	}
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	if e.status(newer) != queueStatusRunning {
		t.Fatal("unmentioned order did not dispatch on the next turn")
	}
}

func TestQueueTakeoverWinsAgainstInFlightDispatch(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("in-flight")
	replacement := e.mustEnqueue("replacement")
	originalStart := e.c.startTurn
	var stop queueStopRequest
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error { stop = req; return nil }
	e.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
		m := queueAppendMatch{queueSteerRequest: queueSteerRequest{
			Key: "take", Prompt: "external run already active", Kind: queueAppendTakeover,
			SupersededBy: replacement, Source: w6Source(),
		}}
		if _, _, err := e.c.appendOrder(ctx, id, m); err != nil {
			t.Fatal(err)
		}
		return originalStart(ctx, instance, req)
	}
	e.c.step(ctx)
	item := e.c.lookup(id)
	if item.Status != queueStatusCancelled || item.SupersededBy != replacement || !stop.Takeover ||
		stop.ItemID != id || stop.Attempt != e.sent[0].Attempt || stop.TurnID == "" {
		t.Fatalf("takeover did not win: %+v, stop %+v", item, stop)
	}
	e.c.report(id, "finished", queueTurnReport{Status: queueReportFailed, Attempt: stop.Attempt, TurnID: stop.TurnID})
	if e.status(id) != queueStatusCancelled {
		t.Fatal("late failure resurrected taken-over order")
	}
}

func TestQueueAppendIdempotencySurvivesEmptyReplacementList(t *testing.T) {
	dir := t.TempDir()
	e := newQCEnv(t, dir)
	id := e.mustEnqueue("task")
	req := queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: "supplement", Prompt: "subsequent payload", Source: w6Source(), Replaces: []string{},
	}}
	if _, _, err := e.c.appendOrder(context.Background(), id, req); err != nil {
		t.Fatal(err)
	}
	after := newQCEnv(t, dir)
	response, _, err := after.c.appendOrder(context.Background(), id, req)
	if err != nil || response.Number != 1 || len(after.c.lookup(id).Steers) != 1 {
		t.Fatalf("replayed append changed: %+v %v", response, err)
	}
}

func TestQueueAppendNeverAcknowledgesPastAnUnsentPredecessor(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("ordered")
	e.c.step(ctx)
	start := e.c.lookup(id)
	appendNumber := func(key string) queueAppendResponse {
		r, _, err := e.c.appendOrder(ctx, id, queueAppendMatch{queueSteerRequest: queueSteerRequest{
			Key: key, Prompt: key, Source: w6Source(),
		}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	var sends int
	e.c.steerTurn = func(_ context.Context, _ string, req queueSteerTurnRequest) (int, error) {
		sends++
		if req.Number != 1 {
			t.Fatalf("out-of-order live append #%d", req.Number)
		}
		// Concurrent sender arrives while the first request has no outcome.
		if r := appendNumber("second"); r.Number != 2 || r.Offered {
			t.Fatalf("second append should be durable but unoffered: %+v", r)
		}
		return http.StatusConflict, errQueueNotRunning
	}
	appendNumber("first")
	_, err := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Tail: "原令已完成",
		Attempt: start.Attempt, QueueReceipt: &queueTurnReceipt{ReadThrough: 2}})
	if err != nil || sends != 1 || e.status(id) != queueStatusQueued {
		t.Fatalf("unseen appends must not finish the order: %v, %d, %s", err, sends, e.status(id))
	}
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	prompt := e.sent[1].DispatchPrompt
	if strings.Index(prompt, "追加 #1") < 0 || strings.Index(prompt, "追加 #2") <= strings.Index(prompt, "追加 #1") {
		t.Fatalf("continuation did not contain both appends in order: %s", prompt)
	}
}

func TestQueueReceiptSettlesSiblingAfterLateFinishOrAppendContinuation(t *testing.T) {
	for _, late := range []bool{false, true} {
		name := "append continuation"
		if late {
			name = "late finish"
		}
		t.Run(name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			same := func(r *queueEnqueueRequest) { r.Line, r.Batch, r.Source = "line", "batch", w6Source() }
			id := e.mustEnqueue("head", same)
			peer := e.mustEnqueue("peer", same)
			e.c.step(ctx)
			start := e.c.lookup(id)
			if late {
				e.busy(qcProject, qcKey, "") // do not launch the sibling while the late report is in transit
				e.advance(time.Second)
				e.c.step(ctx)
				if e.c.lookup(id).Executor != nil {
					t.Fatal("expected lost-finish")
				}
			} else {
				if _, _, err := e.c.appendOrder(ctx, id, queueAppendMatch{queueSteerRequest: queueSteerRequest{
					Key: "unread", Prompt: "read once more", Source: w6Source(),
				}}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := e.c.report(id, "finished", queueTurnReport{
				Status: queueReportDone, Attempt: start.Attempt, TurnID: start.TurnID, Tail: "已处理所列条目",
				QueueReceipt: &queueTurnReceipt{Items: []queueTurnAction{{ID: peer, Action: "done", Reason: "already completed"}}},
			}); err != nil {
				t.Fatal(err)
			}
			want := queueStatusQueued
			if late {
				want = queueStatusDone
			}
			if e.status(id) != want || e.status(peer) != queueStatusDone {
				t.Fatalf("lost explicit sibling outcome: %s / %s", e.status(id), e.status(peer))
			}
		})
	}
}

func TestQueueTakeoverWakesDependencyWithOnlyOwner(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("old")
	replacement := e.mustEnqueue("replacement")
	dep := e.mustEnqueue("dependent", func(r *queueEnqueueRequest) {
		r.WaitsOn, r.Owner = &queueWaits{IDs: []string{id}}, qcSrcKey
	})
	req := queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: "handoff", Prompt: "external executor already running", Source: w6Source(),
		Kind: queueAppendTakeover, SupersededBy: replacement,
	}}
	if _, _, err := e.c.appendOrder(context.Background(), id, req); err != nil {
		t.Fatal(err)
	}
	wakes := e.completions()
	if len(wakes) != 1 || wakes[0].SessionKey != qcSrcKey || !strings.Contains(wakes[0].Prompt, dep) ||
		!strings.Contains(e.c.lookup(dep).LastError, "已取消") {
		t.Fatalf("missing dependency owner notification: %+v, dependent %+v", wakes, e.c.lookup(dep))
	}
}

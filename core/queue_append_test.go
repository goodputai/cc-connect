package core

import (
	"context"
	"net/http"
	"strings"
	"testing"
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
		!strings.Contains(e.sent[1].Prompt, "new instructions") || !strings.Contains(e.sent[1].Prompt, first.Prompt) {
		t.Fatalf("continuation was lost: %+v", e.sent)
	}
	body := queueTurnReport{Status: queueReportDone, Attempt: second.Attempt,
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
	if !strings.Contains(e.sent[0].Prompt, "替换原令这些条款：step 2") || !strings.Contains(e.sent[0].Prompt, "use target B") {
		t.Fatalf("pending replacement not delivered: %s", e.sent[0].Prompt)
	}
	e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, QueueReceipt: &queueTurnReceipt{ReadThrough: 1}})
	req.Key = "new"
	if _, code, _ := e.c.appendOrder(ctx, id, req); code != http.StatusConflict {
		t.Fatalf("terminal append: HTTP %d", code)
	}
}

func TestQueueReceiptMergeAndSupersedeAreAtomicAndLineScoped(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	sameLine := func(r *queueEnqueueRequest) { r.Line, r.Batch, r.Source = "line A", "batch", w6Source() }
	long := func(r *queueEnqueueRequest) { r.Prompt = strings.Repeat("测", 200) }
	head := e.mustEnqueue("head", sameLine)
	merge := e.mustEnqueue("merge", sameLine, long)
	old := e.mustEnqueue("old", sameLine)
	newer := e.mustEnqueue("new", sameLine)
	external := e.mustEnqueue("external", func(r *queueEnqueueRequest) {
		r.Line, r.Batch = "line B", "batch"
	})
	e.c.step(context.Background())
	it := e.c.lookup(head)
	if len(it.DispatchQueue) != 4 || utf8.RuneCountInString(it.DispatchQueue[0].Summary) != 120 {
		t.Fatalf("incorrect lane snapshot: %+v", it.DispatchQueue)
	}
	base := []queueTurnAction{
		{ID: merge, Action: "done", Reason: "verified result"},
		{ID: old, Action: "superseded", By: newer, Reason: "later instructions replace work"},
	}
	bad := append(append([]queueTurnAction{}, base...), queueTurnAction{ID: external, Action: "done", Reason: "wrong line"})
	e.c.mu.Lock()
	_, err := e.c.applyQueueReceiptLocked(it, it.clone(), queueTurnReceipt{Items: bad})
	e.c.mu.Unlock()
	if err == nil || e.status(merge) != queueStatusQueued || e.status(old) != queueStatusQueued {
		t.Fatalf("cross-line receipt should be atomic: %v", err)
	}
	if _, err := e.c.report(head, "finished", queueTurnReport{Status: queueReportDone, QueueReceipt: &queueTurnReceipt{Items: base}}); err != nil {
		t.Fatal(err)
	}
	if e.status(merge) != queueStatusDone || e.status(old) != queueStatusCancelled ||
		e.c.lookup(old).SupersededBy != newer || e.status(external) != queueStatusQueued || e.status(newer) != queueStatusQueued ||
		len(e.completions()) != 3 {
		t.Fatal("expected confirmed per-order outcomes, three receipts, and untouched waiting orders")
	}
}

func TestQueueTakeoverWinsAgainstInFlightDispatch(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("in-flight")
	originalStart := e.c.startTurn
	var stop queueStopRequest
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error { stop = req; return nil }
	e.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
		m := queueAppendMatch{queueSteerRequest: queueSteerRequest{
			Key: "take", Prompt: "external run already active", Kind: queueAppendTakeover,
			SupersededBy: "s5r3", Source: w6Source(),
		}}
		if _, _, err := e.c.appendOrder(ctx, id, m); err != nil {
			t.Fatal(err)
		}
		return originalStart(ctx, instance, req)
	}
	e.c.step(ctx)
	item := e.c.lookup(id)
	if item.Status != queueStatusCancelled || item.SupersededBy != "s5r3" || !stop.Takeover ||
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

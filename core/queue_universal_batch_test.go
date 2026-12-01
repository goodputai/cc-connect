package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestQueueCoalescesNotificationsWithReceipts(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	e := newQCEnv(t, dir)
	main := e.mustEnqueue("main", withSourceNoWake, func(r *queueEnqueueRequest) { r.BoardSnapshot = "A" })
	receipt := addBatchReadCompletion(t, e, "peer", "completion body")
	notice := e.mustEnqueue("notice", withSourceNoWake, func(r *queueEnqueueRequest) {
		r.Coalesce, r.Line, r.Batch, r.Prompt = true, "ops", "B1", "notification body"
	})
	ordinary := e.mustEnqueue("ordinary")
	named := e.mustEnqueue("named", func(r *queueEnqueueRequest) {
		r.Line, r.Batch = "another line", "B2"
		r.Source = &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: "fixture:named:source"}
	})
	appendQueueTestOrder(t, e, main, "primary append")
	e.c.step(ctx)
	active := e.c.lookup(main)
	if len(active.CoalescedCompletions) != 2 ||
		active.CoalescedCompletions[0].ID != receipt || active.CoalescedCompletions[1].ID != notice {
		t.Errorf("automatic mixed batch: %+v, want completion %s and notification %s", active.CoalescedCompletions, receipt, notice)
	}
	if len(active.DispatchQueue) != 2 || active.DispatchQueue[0].ID != ordinary || active.DispatchQueue[1].ID != named {
		t.Errorf("explicit offer should contain only remaining orders: %+v", active.DispatchQueue)
	}
	end := 0
	for _, section := range []string{
		"do main", "primary append", "【本会话全部待办", "【本会话可顺手合并处理的待办正文",
		"【本会话积压回执与通知批量合并｜共 2 条】", "回执 " + receipt + "\ncompletion body",
		"通知令 " + notice + "（工作线 ops｜批次 B1）\nnotification body", "【看板 A 开工快照",
	} {
		index := strings.Index(active.DispatchBody[end:], section)
		if index < 0 {
			t.Errorf("dispatch missing or out of order: %q", section)
			break
		}
		end += index + len(section)
	}
	if strings.Count(active.DispatchBody, notice) != 1 {
		t.Error("notification must appear only in the automatic batch")
	}

	// Reconstruct both the active offer and the notification from the journal.
	for _, id := range []string{main, notice} {
		if err := os.Remove(e.c.itemPath(id)); err != nil {
			t.Fatal(err)
		}
	}
	e = newQCEnv(t, dir)
	if !e.c.lookup(notice).Coalesce || !slices.Equal(e.c.lookup(main).CoalescedCompletions, active.CoalescedCompletions) {
		t.Fatal("journal replay lost the opt-in or dispatched refs")
	}
	if _, err := e.c.report(main, "finished", queueTurnReport{
		Status: queueReportDone, Attempt: active.Attempt, TurnID: active.TurnID, Tail: "completed both tiers",
		QueueReceipt: &queueTurnReceipt{ReadThrough: 1, Items: []queueTurnAction{{ID: named, Action: "done", Reason: "named evidence"}}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{receipt, notice} {
		item := e.c.lookup(id)
		if item.Status != queueStatusDone || item.Result != queueResultDelivered ||
			item.History[len(item.History)-1].Note != "coalesced with "+main {
			t.Errorf("batch companion %s state=%s result=%s history=%+v", id, item.Status, item.Result, item.History)
		}
	}
	wakes := e.completions()
	if e.status(main) != queueStatusDone || e.status(named) != queueStatusDone || e.status(ordinary) != queueStatusQueued ||
		len(wakes) != 1 || wakes[0].SessionKey != "fixture:named:source" {
		t.Errorf("only the named sibling should wake its source: %+v", wakes)
	}
	raw, err := os.ReadFile(e.c.eventsPath())
	if err != nil {
		t.Fatal(err)
	}
	wal := strings.TrimSpace(string(raw))
	last := wal[strings.LastIndexByte(wal, '\n')+1:]
	var event queueStoreEvent
	if err := json.Unmarshal([]byte(last), &event); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(event.Changes))
	for _, item := range event.Changes {
		ids = append(ids, item.ID)
	}
	if len(wakes) == 1 && !slices.Equal(ids, []string{main, named, receipt, notice, wakes[0].ID}) {
		t.Errorf("both tiers and the wake must share one WAL event: %v", ids)
	}

	e.c.step(ctx)
	if e.status(ordinary) == queueStatusRunning {
		e.finish(ordinary, queueReportDone, "ordinary done")
		e.c.step(ctx)
	}
	var laneDispatches []string
	for _, sent := range e.sent {
		if sent.SessionKey == qcKey {
			laneDispatches = append(laneDispatches, sent.ItemID)
		}
	}
	if !slices.Equal(laneDispatches, []string{ordinary}) {
		t.Errorf("notification took an extra turn: dispatched %v in the target lane; want only %s", laneDispatches, ordinary)
	}
}

func appendQueueTestOrder(t *testing.T, e *qcEnv, id, prompt string) {
	t.Helper()
	if _, code, err := e.c.appendOrder(context.Background(), id, queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: prompt, Prompt: prompt, Source: w6Source(),
	}}); code != http.StatusOK || err != nil {
		t.Fatalf("append HTTP %d: %v", code, err)
	}
}

func TestQueueNotificationCoalesceValidationAndRevision(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	mux := http.NewServeMux()
	e.c.register(mux)
	for _, tc := range []struct {
		field, message string
	}{
		{"wake_source_on_finish", "coalesce order cannot wake source on finish"},
		{"new_session", "coalesce order cannot require new_session"},
	} {
		wire := fmt.Sprintf(`{"idempotency_key":%q,"instance":%q,"project":%q,"session_key":%q,"prompt":"notice","coalesce":true,%q:true}`,
			tc.field, qcLocal, qcProject, qcKey, tc.field)
		resp := httptest.NewRecorder()
		mux.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/queue/items", strings.NewReader(wire)))
		if resp.Code != http.StatusBadRequest || !strings.Contains(resp.Body.String(), tc.message) {
			t.Fatalf("%s got HTTP %d: %s", tc.field, resp.Code, resp.Body.String())
		}
	}
	head := e.mustEnqueue("head")
	optIn := func(r *queueEnqueueRequest) { r.Coalesce = true }
	revised := e.mustEnqueue("revised", optIn)
	withAppend := e.mustEnqueue("already appended", optIn)
	appendQueueTestOrder(t, e, withAppend, "prior append")
	e.c.step(ctx)
	if got := e.c.lookup(head).CoalescedCompletions; len(got) != 1 || got[0].ID != revised {
		t.Fatalf("only unappended notification was eligible: %+v", got)
	}
	appendQueueTestOrder(t, e, revised, "new append after dispatch")
	e.finish(head, queueReportDone, "done")
	if e.status(revised) != queueStatusQueued || e.status(withAppend) != queueStatusQueued {
		t.Fatal("an appended notification was automatically closed")
	}
	e.c.step(ctx)
	if e.status(revised) != queueStatusRunning {
		t.Fatal("notification revised after dispatch did not start in its own turn")
	}
}

func TestQueueNotificationLegacySteerStaysOutOfAutoCoalescing(t *testing.T) {
	ctx := context.Background()
	e := newQCEnv(t, t.TempDir())
	notice := e.mustEnqueue("notice", func(r *queueEnqueueRequest) { r.Coalesce = true })
	e.c.steerTurn = func(context.Context, string, queueSteerTurnRequest) (int, error) {
		return http.StatusOK, nil
	}
	e.c.step(ctx)

	const steerPrompt = "preserve legacy steer after retry"
	raw, err := json.Marshal(queueSteerRequest{Key: "legacy", Prompt: steerPrompt})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	e.c.register(mux)
	resp := httptest.NewRecorder()
	mux.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/queue/items/"+notice+"/steer", bytes.NewReader(raw)))
	if resp.Code != http.StatusOK {
		t.Fatalf("legacy steer HTTP %d: %s", resp.Code, resp.Body.String())
	}
	if got := e.c.lookup(notice).Steers; len(got) != 1 || got[0].Number != 0 || got[0].State != queueSteerInjected {
		t.Fatalf("legacy endpoint did not store an unnumbered steer: %+v", got)
	}

	e.finish(notice, queueReportFailed, "retry")
	primary := e.mustEnqueue("priority order", func(r *queueEnqueueRequest) { r.Priority = "P1" })
	executor, err := json.Marshal(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
	if err != nil {
		t.Fatal(err)
	}
	if _, code, err := e.c.patch(notice, queuePatchRequest{Executor: executor}); code != http.StatusOK || err != nil {
		t.Fatalf("reassign notification HTTP %d: %v", code, err)
	}
	e.c.step(ctx)
	active := e.c.lookup(primary)
	if len(active.CoalescedCompletions) != 0 || len(active.DispatchQueue) != 1 ||
		active.DispatchQueue[0].ID != notice || !strings.Contains(active.DispatchBody, steerPrompt) {
		t.Fatalf("notification with an unnumbered steer should be offered explicitly: %q", active.DispatchBody)
	}
	e.finish(primary, queueReportDone, "processed primary only")
	if e.status(notice) != queueStatusQueued {
		t.Fatal("notification with an unnumbered steer was closed without a named outcome")
	}
	e.c.step(ctx)
	if got := e.c.lookup(notice); got.Status != queueStatusRunning || !strings.Contains(got.DispatchBody, steerPrompt) {
		t.Fatalf("notification did not dispatch with its legacy steer: %q, state=%s", got.DispatchBody, got.Status)
	}
}

func TestQueuePreemptedCompletionReoffersCoalescedNotification(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	main := addBatchReadCompletion(t, e, "current", "running completion")
	notice := e.mustEnqueue("first notice", func(r *queueEnqueueRequest) { r.Coalesce = true; r.Batch = "B42" })
	e.c.step(ctx)
	if got := e.c.lookup(main).CoalescedCompletions; len(got) != 1 || got[0].ID != notice {
		t.Fatalf("completion did not offer notification: %+v", got)
	}
	replacement := e.mustEnqueue("new order")
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error { return nil }
	preemptCompletion(t, e, main, replacement)
	if len(e.c.lookup(main).CoalescedCompletions) != 0 || e.status(notice) != queueStatusQueued {
		t.Fatal("preemption retained stale automatic refs or consumed the notification")
	}
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	next := e.c.lookup(replacement)
	if len(next.CoalescedCompletions) != 2 || !strings.Contains(next.DispatchBody, "通知令 "+notice+"（批次 B42）") {
		t.Fatalf("replacement did not reoffer notification: %q", next.DispatchBody)
	}
	e.finish(replacement, queueReportDone, "new order handled both")
	if e.status(main) != queueStatusDone || e.status(notice) != queueStatusDone {
		t.Fatal("reoffered items were not completed")
	}
}

func TestQueueBatchOrderBodyBudgetsAndAppends(t *testing.T) {
	for _, name := range []string{"count", "bytes"} {
		t.Run(name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			main := e.mustEnqueue("main")
			total, shown := 10, 8
			if name == "bytes" {
				total, shown = 3, 1
			}
			for index := range total {
				id := e.mustEnqueue(fmt.Sprintf("order %d", index), func(r *queueEnqueueRequest) {
					r.Line, r.Batch = "other", "B-Other"
					r.Title, r.Prompt = fmt.Sprintf("summary %d", index), fmt.Sprintf("full. %d.", index)
					if name == "bytes" {
						r.Prompt += strings.Repeat("文", 3000)
					}
				})
				if index == 0 {
					appendQueueTestOrder(t, e, id, "read this real append")
					item := e.c.lookup(id)
					item.Steers = append(item.Steers, queueSteerRecord{
						queueSteerRequest: queueSteerRequest{Kind: queueAppendSupplement, Prompt: "rejected append"},
						State:             queueSteerRejected,
					})
					e.c.mu.Lock()
					err := e.c.commitLocked("fixture rejected append", item)
					e.c.mu.Unlock()
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			e.c.step(context.Background())
			active := e.c.lookup(main)
			if len(active.DispatchQueue) != total || !strings.Contains(active.DispatchBody, fmt.Sprintf("待办正文｜共 %d 条】", shown)) {
				t.Fatalf("summary or inline count incorrect: %d offers", len(active.DispatchQueue))
			}
			_, body, ok := strings.Cut(active.DispatchBody, "【本会话可顺手合并处理的待办正文")
			if !ok || len(body) > queueBatchOrderBytes || !strings.Contains(body, "工作线 other｜批次 B-Other）｜追加 1 条") ||
				!strings.Contains(body, "read this real append") || strings.Contains(body, "rejected append") {
				t.Fatalf("inline section metadata, appendix or budget incorrect: %d bytes", len(body))
			}
			for index := range total {
				if got := strings.Contains(body, fmt.Sprintf("full. %d.", index)); got != (index < shown) {
					t.Errorf("order %d full body present = %v, want %v", index, got, index < shown)
				}
			}
		})
	}
}

func TestQueueBatchReceiptRejectsIneligibleDoneAtomically(t *testing.T) {
	for _, name := range []string{"dependencies", "append sequence", "blocked", "not offered", "changed revision", "retry held", "no reason", "unexpected replacement"} {
		t.Run(name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			main := e.mustEnqueue("main")
			first := e.mustEnqueue("valid first action", withSourceNoWake)
			configure := func(r *queueEnqueueRequest) {}
			if name == "dependencies" {
				dep := e.mustEnqueue("dependency", func(r *queueEnqueueRequest) {
					r.Instance, r.Project, r.SessionKey, r.Title = "", "", "", "not finished"
				})
				configure = func(r *queueEnqueueRequest) { r.WaitsOn = &queueWaits{IDs: []string{dep}} }
			}
			var last string
			if name != "not offered" {
				last = e.mustEnqueue("last action", configure)
			}
			if name == "append sequence" {
				appendQueueTestOrder(t, e, last, "read me")
			}
			if name == "retry held" {
				item := e.c.lookup(last)
				item.RetryHeld = true
				e.c.mu.Lock()
				err := e.c.commitLocked("held test order", item)
				e.c.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}
			e.c.step(context.Background())
			body := queueTurnReport{Status: queueReportDone, Tail: "done main"}
			bad := queueTurnAction{ID: last, Action: "done", Reason: "recorded proof"}
			switch name {
			case "blocked":
				body.FirstLine = "【阻塞】waiting for evidence"
			case "not offered":
				last = e.mustEnqueue("arrived after dispatch")
				bad.ID = last
			case "changed revision":
				if _, code, err := e.c.patch(last, queuePatchRequest{Reason: "changed after dispatch"}); code != http.StatusOK || err != nil {
					t.Fatalf("patch HTTP %d: %v", code, err)
				}
			case "no reason":
				bad.Reason = " "
			case "unexpected replacement":
				bad.By = first
			}
			body.QueueReceipt = &queueTurnReceipt{Items: []queueTurnAction{
				{ID: first, Action: "done", Reason: "valid proof"}, bad,
			}}
			if _, err := e.c.report(main, "finished", body); err != nil {
				t.Fatal(err)
			}
			head := e.c.lookup(main)
			if head.Status != queueStatusDone || !strings.Contains(head.History[len(head.History)-1].Note, "queue receipt rejected") ||
				e.status(first) != queueStatusQueued || e.status(last) != queueStatusQueued || len(e.completions()) != 0 {
				t.Fatalf("invalid outcome escaped atomic rejection: %+v", head.History)
			}
		})
	}
}

func TestQueueReservedHighPrioritySurvivesReceiptFlood(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	for i := range 20 {
		addBatchReadCompletion(t, e, fmt.Sprint(i), "queued callback")
	}
	mux := http.NewServeMux()
	e.c.register(mux)
	enqueue := func(key, priority string, want int) string {
		t.Helper()
		raw, err := json.Marshal(queueEnqueueRequest{
			IdempotencyKey: key, Instance: qcLocal, Project: qcProject, SessionKey: qcKey, Priority: priority, Prompt: "patrol",
		})
		if err != nil {
			t.Fatal(err)
		}
		resp := httptest.NewRecorder()
		mux.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/v1/queue/items", bytes.NewReader(raw)))
		if resp.Code != want {
			t.Fatalf("%s with 20 completion receipts: HTTP %d, want %d, %s", key, resp.Code, want, resp.Body)
		}
		if want == http.StatusTooManyRequests {
			return ""
		}
		var item queueEnqueueResponse
		if err := json.Unmarshal(resp.Body.Bytes(), &item); err != nil {
			t.Fatal(err)
		}
		return item.ID
	}
	patrol := enqueue("cron:patrol:20261201T1230", "P1", http.StatusCreated)
	if got := enqueue("cron:patrol:20261201T1300", "P1", http.StatusOK); got != patrol {
		t.Fatalf("pending patrol was not reused: got %s, want %s", got, patrol)
	}
	for i := range 3 {
		enqueue(fmt.Sprintf("high %d", i), "P1", http.StatusCreated)
	}
	enqueue("fifth high", "P0", http.StatusTooManyRequests)
	e.c.step(context.Background())
	active := e.c.lookup(patrol)
	if !slices.Equal(e.sentIDs(), []string{patrol}) || len(active.CoalescedCompletions) != 12 {
		t.Fatalf("patrol should start first with 12 receipts: dispatched=%v refs=%+v", e.sentIDs(), active.CoalescedCompletions)
	}
	e.finish(patrol, queueReportDone, "completed first batch")
	if got := len(e.completions()); got != 8 {
		t.Fatalf("remaining receipts = %d, want 8", got)
	}
}

func TestQueueReservedHighPriorityPatchAdmission(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	for i := range 16 {
		e.mustEnqueue(fmt.Sprintf("ordinary %d", i))
	}
	executor, err := json.Marshal(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
	if err != nil {
		t.Fatal(err)
	}
	move := func(key, priority string, want int) {
		t.Helper()
		id := e.mustEnqueue(key, func(r *queueEnqueueRequest) {
			r.Instance, r.Project, r.SessionKey = "", "", ""
			r.Title, r.Priority = key, priority
		})
		if item, code, err := e.c.patch(id, queuePatchRequest{Executor: executor}); code != want ||
			(want == http.StatusOK && (err != nil || item.Executor == nil)) {
			t.Fatalf("patch %s HTTP %d, want %d: %v", key, code, want, err)
		}
		if want != http.StatusOK && e.c.lookup(id).Executor != nil {
			t.Fatal("rejected patch changed executor")
		}
	}
	move("overflow ordinary", "P3", http.StatusTooManyRequests)
	for i := range 6 {
		addBatchReadCompletion(t, e, fmt.Sprint(i), "overflow callback")
	}
	for i := range 4 {
		move(fmt.Sprintf("high %d", i), "P0", http.StatusOK)
	}
	move("overflow high", "P1", http.StatusTooManyRequests)
}

func TestQueueReservedHighPriorityRejectsSameLaneDowngrade(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	for i := range 16 {
		e.mustEnqueue(fmt.Sprintf("ordinary %d", i))
	}
	var high string
	for i := range 4 {
		high = e.mustEnqueue(fmt.Sprintf("high %d", i), func(r *queueEnqueueRequest) { r.Priority = "P1" })
	}

	before := e.c.lookup(high)
	priority := "P2"
	if _, code, err := e.c.patch(high, queuePatchRequest{Priority: &priority}); code != http.StatusTooManyRequests ||
		err == nil || err.Error() != "session queue is full" {
		t.Fatalf("same-lane downgrade in full lane: HTTP %d %v, want 429", code, err)
	}
	if got := e.c.lookup(high); got.Priority != "P1" || got.Revision != before.Revision {
		t.Fatalf("refused downgrade changed the queued order: priority %s, revision %d", got.Priority, got.Revision)
	}
}

func TestQueueReservedHighPriorityRejectsOrderCapWithNoUrgentOrders(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	// Seed the order-only queue directly, as if it were restored from an
	// earlier version that allowed ordinary orders to occupy every slot.
	for i := range 20 {
		item := &queueItem{IdempotencyKey: fmt.Sprintf("legacy %d", i), Kind: queueKindOrder, Priority: "P2", Prompt: "ordinary"}
		item.assign(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
		e.c.mu.Lock()
		e.c.prepareLocked(item)
		err := e.c.commitLocked("legacy order fixture", item)
		e.c.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}

	if _, code := e.enqueue("urgent after 20 orders", func(r *queueEnqueueRequest) { r.Priority = "P1" }); code != http.StatusTooManyRequests {
		t.Fatalf("21st order in an order-only lane: HTTP %d, want 429", code)
	}
}

func TestQueueBatchReceiptLimitIncludesHighSlots(t *testing.T) {
	marshal := func(n int) string {
		t.Helper()
		raw, err := json.Marshal(queueTurnReceipt{Items: make([]queueTurnAction, n)})
		if err != nil {
			t.Fatal(err)
		}
		return "【队列处理】" + string(raw)
	}
	if got := parseQueueReceipt(marshal(25)); got == nil || got.Invalid || len(got.Items) != 25 {
		t.Fatalf("receipt should accept 25 items: %+v", got)
	}
	if got := parseQueueReceipt(marshal(26)); got == nil || !got.Invalid {
		t.Fatalf("receipt should reject 26 items: %+v", got)
	}
}

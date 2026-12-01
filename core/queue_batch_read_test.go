package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func addBatchReadCompletion(t *testing.T, e *qcEnv, seq, prompt string) string {
	t.Helper()
	item := &queueItem{IdempotencyKey: "cb:fixture:" + seq, Kind: queueKindCompletion, Prompt: prompt}
	item.assign(&queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey})
	e.c.mu.Lock()
	defer e.c.mu.Unlock()
	e.c.prepareLocked(item)
	if err := e.c.commitLocked("fixture completion", item); err != nil {
		t.Fatal(err)
	}
	return item.ID
}

func TestQueueCoalescesThreeCompletionReceiptsAtomically(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	first := addBatchReadCompletion(t, e, "1", "第一条")
	second := addBatchReadCompletion(t, e, "2", "第二条")
	third := addBatchReadCompletion(t, e, "3", "第三条")
	e.c.step(context.Background())
	if len(e.sent) != 1 || e.sent[0].ItemID != first {
		t.Fatalf("expected one dispatch: %+v", e.sent)
	}
	if got := e.c.lookup(first).CoalescedCompletions; len(got) != 2 || got[0].ID != second || got[1].ID != third {
		t.Fatalf("dispatched refs = %+v; want %s, %s", got, second, third)
	}
	prompt := e.sent[0].DispatchPrompt
	if !strings.Contains(prompt, "第一条") || !strings.Contains(prompt, second+"\n第二条") ||
		!strings.Contains(prompt, third+"\n第三条") {
		t.Fatalf("missing receipt bodies: %q", prompt)
	}
	e.finish(first, queueReportDone, "三条回执均已处理")
	for _, id := range []string{first, second, third} {
		item := e.c.lookup(id)
		if item.Status != queueStatusDone || item.Result != queueResultDelivered || item.FinishedAt == nil ||
			len(item.CoalescedCompletions) != 0 {
			t.Fatalf("receipt %s not delivered: %+v", id, item)
		}
	}
	e.c.step(context.Background())
	if len(e.sent) != 1 {
		t.Fatalf("merged receipts woke the same lane again: %+v", e.sent)
	}
	wal, err := os.ReadFile(e.c.eventsPath())
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(wal)), "\n")
	var last queueStoreEvent
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil || len(last.Changes) != 3 {
		t.Fatalf("finish not atomic: %s (decode %v)", lines[len(lines)-1], err)
	}
	events, _ := e.c.itemEvents(second)
	if events[len(events)-1].Note != "coalesced with "+first {
		t.Fatalf("missing merge audit event: %+v", events)
	}
}

func TestQueueCoalescedFailureKeepsReceipts(t *testing.T) {
	for _, name := range []string{"failed", "empty", "blocked", "lost-finish", "append continuation", "takeover", "delivery unconfirmed", "feature disabled"} {
		t.Run(name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			e.c.disableQueueBrief = name == "feature disabled"
			head := e.mustEnqueue("primary")
			var replacement string
			if name == "takeover" {
				replacement = e.mustEnqueue("successor")
			}
			peer := addBatchReadCompletion(t, e, "failure", "仍须交付")
			notice := e.mustEnqueue("notice", func(r *queueEnqueueRequest) { r.Coalesce = true })
			e.c.step(ctx)
			active := e.c.lookup(head)
			wantRefs := 2
			if name == "feature disabled" {
				wantRefs = 0
			}
			if len(active.CoalescedCompletions) != wantRefs {
				t.Fatalf("initial refs: %+v", active.CoalescedCompletions)
			}
			body := queueTurnReport{Status: queueReportDone, Tail: "有效交付"}
			switch name {
			case "failed":
				body.Status, body.Reason = queueReportFailed, "fixture failed"
			case "empty":
				body.Tail = " (empty response) "
			case "blocked":
				body.Tail, body.FirstLine = "【阻塞】等待输入", "【阻塞】等待输入"
			case "delivery unconfirmed":
				body.Reason = "delivery_unconfirmed"
			case "lost-finish":
				e.busy(qcProject, qcKey, "")
				e.advance(time.Second)
				e.c.step(ctx)
				if !strings.HasPrefix(e.c.lookup(head).LastError, "lost-finish") {
					t.Fatal("lost-finish control did not fail the primary")
				}
			case "append continuation":
				if _, _, err := e.c.appendOrder(ctx, head, queueAppendMatch{queueSteerRequest: queueSteerRequest{
					Key: "new-instructions", Prompt: "一条未读追加", Source: w6Source(),
				}}); err != nil {
					t.Fatal(err)
				}
			case "takeover":
				if _, _, err := e.c.appendOrder(ctx, head, queueAppendMatch{queueSteerRequest: queueSteerRequest{
					Key: "takeover", Kind: queueAppendTakeover, Prompt: "已接手", SupersededBy: replacement, Source: w6Source(),
				}}); err != nil {
					t.Fatal(err)
				}
			}
			if name != "lost-finish" && name != "takeover" {
				if _, err := e.c.report(head, "finished", body); err != nil {
					t.Fatal(err)
				}
			}
			if e.status(peer) != queueStatusQueued || e.status(notice) != queueStatusQueued ||
				len(e.c.lookup(head).CoalescedCompletions) != 0 {
				t.Fatal("companion receipt disappeared or stale refs were retained")
			}
			e.idle(qcProject, qcKey)
			e.c.step(ctx)
			current := e.c.lookup(peer)
			if current.Status == queueStatusQueued {
				if name != "append continuation" || len(e.c.lookup(head).CoalescedCompletions) != 2 {
					// A takeover replacement also runs ahead of the receipt and consumes it.
					if name != "takeover" || len(e.c.lookup(replacement).CoalescedCompletions) != 2 {
						t.Fatalf("receipt did not become dispatchable again: %+v", e.sent)
					}
				}
			}
		})
	}
}

func TestQueueCoalescedLimitAndRevision(t *testing.T) {
	for _, name := range []string{"count cap", "byte cap"} {
		t.Run(name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			first := addBatchReadCompletion(t, e, "head", "first")
			total, prompt, expected := 15, "small", queueCoalesceLimit
			if name == "byte cap" {
				total, prompt, expected = 3, strings.Repeat("回", 5500), 1
			}
			ids := make([]string, 0, total)
			for i := range total {
				ids = append(ids, addBatchReadCompletion(t, e, "row-"+string(rune('a'+i)), prompt))
			}
			e.c.step(context.Background())
			if got := e.c.lookup(first); len(got.CoalescedCompletions) != expected || len(got.DispatchBody)-len(got.Prompt) > queueCoalesceBytes {
				t.Fatalf("cap not respected: got %d refs, %d bytes", len(got.CoalescedCompletions), len(got.DispatchBody))
			}
			if _, _, err := e.c.patch(ids[0], queuePatchRequest{Reason: "revised during dispatch"}); err != nil {
				t.Fatal(err)
			}
			e.finish(first, queueReportDone, "delivered")
			for index, id := range ids {
				want := queueStatusQueued
				if index > 0 && index < expected {
					want = queueStatusDone
				}
				if got := e.status(id); got != want {
					t.Fatalf("receipt %d = %s, want %s", index, got, want)
				}
			}
		})
	}
}

func TestQueueCoalescedRecoveryAndLegacyRecords(t *testing.T) {
	dir := t.TempDir()
	e := newQCEnv(t, dir)
	first := addBatchReadCompletion(t, e, "legacy", "old WAL and snapshot")
	peer := addBatchReadCompletion(t, e, "legacy-peer", "other old receipt")
	raw, err := os.ReadFile(e.c.itemPath(first))
	if err != nil || strings.Contains(string(raw), "coalesced_completions") || strings.Contains(string(raw), "board_snapshot") {
		t.Fatalf("legacy snapshot should omit all new fields: %s (%v)", raw, err)
	}
	e = newQCEnv(t, dir)
	e.c.step(context.Background())
	before := e.c.lookup(first)
	if len(before.CoalescedCompletions) != 1 {
		t.Fatal("dispatch is missing WAL refs")
	}
	if err := os.Remove(e.c.itemPath(first)); err != nil {
		t.Fatal(err)
	}
	resumed := newQCEnv(t, dir)
	running := resumed.c.lookup(first)
	if running.Status != queueStatusRunning || len(running.CoalescedCompletions) != 1 {
		t.Fatalf("dispatch not restored from WAL: %+v", running)
	}
	if _, err := resumed.c.report(first, "finished", queueTurnReport{Attempt: before.Attempt,
		TurnID: before.TurnID, Status: queueReportDone, Tail: "done after center restart"}); err != nil {
		t.Fatal(err)
	}
	if resumed.status(first) != queueStatusDone || resumed.status(peer) != queueStatusDone {
		t.Fatal("queue restart lost the batch completion")
	}
}

func TestQueueCronBoardSnapshotAndReceipts(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	engine, _, agent := qxEnv(t)
	mux := http.NewServeMux()
	e.c.register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	remote, err := newQueueRemote(QueuePeerConfig{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: remote.enqueueCron})
	job := &CronJob{ID: "patrol", Project: qcProject, SessionKey: qcKey, Prompt: "巡检", Description: "总管巡检",
		SessionMode: "new_per_run", QueueDispatch: true, QueueBoardSnapshot: "A"}
	left := addBatchReadCompletion(t, e, "cron1", "第一份线交付")
	right := addBatchReadCompletion(t, e, "cron2", "第二份线交付")
	zero := e.clock
	if err := engine.executeCronJobAt(job, zero); err != nil {
		t.Fatal(err)
	}
	if err := engine.executeCronJobAt(job, zero.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	select {
	case started := <-agent.started:
		t.Fatalf("queued cron started a local turn: %+v", started)
	default:
	}
	cronID := e.c.keys["cron:patrol:"+zero.UTC().Format("20060102T1504")]
	cron := e.c.lookup(cronID)
	if cron == nil || cron.Board != "" || cron.BoardSnapshot != "A" || !cron.NewSession ||
		cron.WakeSourceOnFinish || cron.Line != "cron:patrol" || cron.Title != "总管巡检" || !cron.Visible.PostToChat ||
		len(cron.CoalescedCompletions) != 0 || cron.DispatchBody != "" || len(e.c.items) != 3 {
		t.Fatalf("wrong cron enqueue or duplicate: %+v (items=%d)", cron, len(e.c.items))
	}
	otherID := func(key, board, due string) string {
		t.Helper()
		resp, code, err := e.c.enqueue(queueEnqueueRequest{IdempotencyKey: key, Title: key, Line: "监督",
			Due: due, Board: &queueBoard{Name: board}, Owner: "gemini", Batch: "P1"})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("board fixture: HTTP %d %v", code, err)
		}
		return resp.ID
	}
	old := otherID("old-finished", "A", "")
	if _, _, err := e.c.patch(old, queuePatchRequest{State: queueStatusDone, Reason: "old"}); err != nil {
		t.Fatal(err)
	}
	e.advance(36 * time.Minute)
	overdue := otherID("new-overdue", "A", zero.Format(time.RFC3339))
	recent := otherID("recent-finished", "A", "")
	running := otherID("new-running", "A", "")
	excluded := otherID("other-board", "B", "")
	if _, _, err := e.c.patch(recent, queuePatchRequest{State: queueStatusCancelled, Reason: "superseded"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.c.patch(running, queuePatchRequest{State: queueStatusRunning}); err != nil {
		t.Fatal(err)
	}
	e.advance(7 * time.Second)
	e.c.step(context.Background())
	got := e.c.lookup(cronID)
	if len(e.sent) != 1 || e.sent[0].ItemID != cronID || len(got.CoalescedCompletions) != 2 {
		t.Fatalf("cron did not dispatch with both receipts: %+v", got)
	}
	for _, value := range []string{left, right, overdue, recent, running, "第一份线交付", "看板 A 开工快照",
		`"overdue":true`, `"running_seconds":7`, `"finished_at":`, "近 35 分钟终态 1"} {
		if !strings.Contains(got.DispatchBody, value) {
			t.Fatalf("snapshot omitted %s: %s", value, got.DispatchBody)
		}
	}
	for _, omitted := range []string{old, excluded} {
		if strings.Contains(got.DispatchBody, omitted) {
			t.Fatalf("snapshot contains an out-of-scope item: %s", omitted)
		}
	}
	if err := engine.executeCronJobAt(job, zero.Add(time.Minute)); err != nil || len(e.c.items) != 8 {
		t.Fatalf("covered minute retry after dispatch created a duplicate: %v, %d items", err, len(e.c.items))
	}
	e.finish(cronID, queueReportDone, "巡检已确认")
	if e.status(left) != queueStatusDone || e.status(right) != queueStatusDone {
		t.Fatal("patrol did not atomically close both receipts")
	}
}

func TestQueueCronLegacyAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		optIn  bool
		status int
	}{
		{"legacy local", false, 0},
		{"network unavailable", true, 0},
		{"center 503", true, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, _, agent := qxEnv(t)
			attempts := make(chan struct{}, 1)
			engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
				attempts <- struct{}{}
				return queueEnqueueResponse{}, tc.status, errors.New("fixture center unreachable")
			}})
			prompt := "RUN-CRON-LOCALLY"
			job := &CronJob{ID: "patrol", Project: "test", SessionKey: "test:chat:commander", Prompt: prompt, QueueDispatch: tc.optIn}
			done := make(chan error, 1)
			go func() { done <- engine.ExecuteCronJob(job) }()
			tfNext(t, agent, prompt).s.finish("LOCAL-RESULT")
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("local cron: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("local cron never finished")
			}
			if (len(attempts) == 1) != tc.optIn {
				t.Fatalf("queue attempts = %d", len(attempts))
			}
			qxIdle(t, engine, job.SessionKey)
		})
	}
}

func TestCronQueueFieldsValidateAndPersist(t *testing.T) {
	store, err := NewCronStore(filepath.Join(t.TempDir(), "cron.json"))
	if err != nil {
		t.Fatal(err)
	}
	job := &CronJob{ID: "patrol", SessionKey: "test:chat:user", Prompt: "巡检"}
	if err := store.Add(job); err != nil {
		t.Fatal(err)
	}
	if store.Update(job.ID, "queue_board_snapshot", "A") || !store.Update(job.ID, "queue_dispatch", true) ||
		store.Update(job.ID, "queue_board_snapshot", "UNKNOWN") || !store.Update(job.ID, "queue_board_snapshot", "A") ||
		store.Update(job.ID, "queue_dispatch", false) {
		t.Fatal("queue cron edit did not enforce field dependencies")
	}
	got := store.Get(job.ID)
	if !got.QueueDispatch || got.QueueBoardSnapshot != "A" || !store.Update(job.ID, "queue_board_snapshot", "") ||
		!store.Update(job.ID, "queue_dispatch", false) {
		t.Fatalf("cron fields failed to read back or clear: %+v", got)
	}
}

func TestQueueBoardSnapshotCapsRowsAndBytes(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		shown      int
	}{
		{"rows", "short", queueSnapshotLimit},
		{"bytes", strings.Repeat("长", 300), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			head := e.mustEnqueue("snapshot", func(req *queueEnqueueRequest) { req.BoardSnapshot = "A" })
			var overdueID string
			for i := range 45 {
				req := queueEnqueueRequest{IdempotencyKey: "snapshot-" + string(rune('a'+i)),
					Title: "board item", Priority: "P1", Line: tc.line, Board: &queueBoard{Name: "A"}}
				if i == 44 {
					req.Due, req.Priority = e.clock.Add(-time.Minute).Format(time.RFC3339), "P3"
				}
				res, _, err := e.c.enqueue(req)
				if err != nil {
					t.Fatal(err)
				}
				if i == 44 {
					overdueID = res.ID
				}
			}
			e.c.step(context.Background())
			item := e.c.lookup(head)
			snapshot := strings.TrimPrefix(item.DispatchBody, item.Prompt)
			count := strings.Count(snapshot, "{\"id\":")
			_, firstRow, _ := strings.Cut(strings.TrimSpace(snapshot), "\n")
			if !strings.HasPrefix(firstRow, `{"id":"`+overdueID+`"`) {
				t.Fatalf("the overdue row was not first before truncation: %s", snapshot)
			}
			if len(snapshot) > queueSnapshotBytes || !strings.Contains(snapshot, "共 45 条") ||
				!strings.Contains(snapshot, "已截断") || (tc.shown > 0 && count != tc.shown) ||
				(tc.shown == 0 && (count == 0 || count >= queueSnapshotLimit)) {
				t.Fatalf("invalid snapshot cap: rows=%d bytes=%d, want %d rows or byte truncation", count, len(snapshot), tc.shown)
			}
		})
	}
}

func TestQueueBoardSnapshotDisabled(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	e.c.disableQueueBrief = true
	head := e.mustEnqueue("snapshot disabled", func(req *queueEnqueueRequest) { req.BoardSnapshot = "A" })
	if _, _, err := e.c.enqueue(queueEnqueueRequest{IdempotencyKey: "board-row", Title: "confined to board", Board: &queueBoard{Name: "A"}}); err != nil {
		t.Fatal(err)
	}
	e.c.step(context.Background())
	if len(e.sent) != 1 || e.sent[0].ItemID != head || e.sent[0].DispatchPrompt != "" {
		t.Fatalf("disabled board snapshot leaked into dispatch: %+v", e.sent)
	}
}

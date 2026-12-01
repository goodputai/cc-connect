package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func completionTakeover(replacement string) queueAppendMatch {
	return queueAppendMatch{queueSteerRequest: queueSteerRequest{
		Key: "takeover", Kind: queueAppendTakeover, SupersededBy: replacement,
		Source: w6Source(), Prompt: "run the new order",
	}}
}

func preemptCompletion(t *testing.T, e *qcEnv, id, replacement string) queueAppendResponse {
	t.Helper()
	res, status, err := e.c.appendOrder(context.Background(), id, completionTakeover(replacement))
	if status != http.StatusOK || err != nil {
		t.Fatalf("takeover HTTP %d: %v", status, err)
	}
	return res
}

func TestQueueCompletionPreemptCoalescesIntoSamePriorityOrder(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	head := addBatchReadCompletion(t, e, "first", "first receipt")
	peer := addBatchReadCompletion(t, e, "second", "second receipt")
	last := addBatchReadCompletion(t, e, "third", "third receipt")
	e.c.step(ctx)
	old := e.c.lookup(head)
	if old.Priority != "P2" || len(old.CoalescedCompletions) != 2 || old.TurnID == "" {
		t.Fatalf("expected P2 completion with two companions, got %+v", old)
	}
	order := e.mustEnqueue("replace", func(req *queueEnqueueRequest) {
		req.Priority = "P2"
		req.Board = &queueBoard{Name: "A"}
	})
	var stops []queueStopRequest
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		stops = append(stops, req)
		return nil
	}
	mux := http.NewServeMux()
	e.c.register(mux)
	raw, err := json.Marshal(completionTakeover(order).queueSteerRequest)
	if err != nil {
		t.Fatal(err)
	}
	resp := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/queue/items/"+head+"/append", bytes.NewReader(raw))
	mux.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK {
		t.Fatalf("takeover HTTP %d: %s", resp.Code, resp.Body.String())
	}
	wantStop := queueStopRequest{ItemID: head, Attempt: old.Attempt, TurnID: old.TurnID, Takeover: true}
	if !slices.Equal(stops, []queueStopRequest{wantStop}) {
		t.Fatalf("wrong takeover stop: %+v", stops)
	}
	requeued := e.c.lookup(head)
	if requeued.Status != queueStatusQueued || requeued.PreemptedBy != order ||
		requeued.Attempt != "" || requeued.TurnID != "" || requeued.DispatchedAt != nil ||
		requeued.StartedAt != nil || requeued.ExecutionStartedAt != nil || requeued.DispatchBody != "" ||
		len(requeued.CoalescedCompletions) != 0 || len(requeued.Steers) != 1 ||
		!requeued.TakeoverStopAccepted || requeued.PreemptStopAttempt != "" || requeued.PreemptStopTurnID != "" {
		t.Fatalf("old receipt not cleanly requeued: %+v", requeued)
	}
	if e.status(peer) != queueStatusQueued || e.status(last) != queueStatusQueued {
		t.Fatal("the old round settled its companions")
	}
	for _, result := range []string{queueReportFailed, queueReportDone} {
		code, err := e.c.report(head, "finished", queueTurnReport{
			Status: result, Attempt: old.Attempt, TurnID: old.TurnID, Tail: "late result",
		})
		if code != http.StatusOK || err != nil || e.c.lookup(head).Revision != requeued.Revision {
			t.Fatalf("old %s report modified the requeued receipt: HTTP %d %v", result, code, err)
		}
	}
	board, err := e.c.list(map[string][]string{"board": {"A"}})
	if err != nil || len(board) != 1 || board[0].ID != order || !board[0].PreemptNext {
		t.Fatalf("board did not expose replacement rank: %v %v", board, err)
	}

	e.c.mu.Lock()
	position := e.c.positionLocked(e.c.items[order])
	dispatchable := e.c.queueItemDispatchableLocked(e.c.items[head])
	e.c.mu.Unlock()
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	if !slices.Equal(e.sentIDs(), []string{head, order}) || position != 1 || !dispatchable {
		t.Fatalf("same-P2 dispatch = %v; want old receipt %s then replacement %s (position=%d receipt-eligible=%v)",
			e.sentIDs(), head, order, position, dispatchable)
	}
	dispatch := e.c.lookup(order)
	for _, id := range []string{head, peer, last} {
		if !strings.Contains(dispatch.DispatchBody, "回执 "+id+"\n") {
			t.Fatalf("replacement missing %s: %q", id, dispatch.DispatchBody)
		}
	}
	e.finish(order, queueReportDone, "processed the new order and all receipts")
	for _, id := range []string{head, peer, last} {
		item := e.c.lookup(id)
		if item.Status != queueStatusDone || item.Result != queueResultDelivered || item.PreemptedBy != "" ||
			item.History[len(item.History)-1].Note != "coalesced with "+order {
			t.Fatalf("receipt %s not atomically delivered: %+v", id, item)
		}
	}
	wal, err := os.ReadFile(e.c.eventsPath())
	if err != nil {
		t.Fatal(err)
	}
	records := strings.Split(strings.TrimSpace(string(wal)), "\n")
	var finish queueStoreEvent
	if err := json.Unmarshal([]byte(records[len(records)-1]), &finish); err != nil || len(finish.Changes) != 4 {
		t.Fatalf("expected one transaction for order and three receipts: %+v, %v", finish.Changes, err)
	}
	e.c.step(ctx)
	if len(e.sentIDs()) != 2 {
		t.Fatalf("receipt prompted a redundant turn: %v", e.sentIDs())
	}
}

func TestQueueCompletionPreemptDoesNotStarve(t *testing.T) {
	for _, scenario := range []string{"replacement failed", "replacement cancelled", "count cap", "byte cap"} {
		t.Run(scenario, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			prompt := "old receipt"
			if scenario == "byte cap" {
				prompt = strings.Repeat("r", queueCoalesceBytes)
			}
			head := addBatchReadCompletion(t, e, "old", prompt)
			e.c.step(ctx)
			old := e.c.lookup(head)
			order := e.mustEnqueue("replacement", func(req *queueEnqueueRequest) {
				if scenario == "count cap" {
					req.Priority = "P1"
				}
			})
			preemptCompletion(t, e, head, order)
			if scenario == "count cap" {
				for i := range queueCoalesceLimit {
					id := addBatchReadCompletion(t, e, string(rune('a'+i)), "other receipt")
					priority := "P1"
					if _, _, err := e.c.patch(id, queuePatchRequest{Priority: &priority}); err != nil {
						t.Fatal(err)
					}
				}
			}
			e.idle(qcProject, qcKey)
			switch scenario {
			case "replacement cancelled":
				if _, _, err := e.c.patch(order, queuePatchRequest{State: queueStatusCancelled, Reason: "no longer needed"}); err != nil {
					t.Fatal(err)
				}
			default:
				e.c.step(ctx)
				if e.status(order) != queueStatusRunning {
					t.Fatalf("replacement did not dispatch first: %v", e.sentIDs())
				}
				status := queueReportDone
				if scenario == "replacement failed" {
					status = queueReportFailed
				}
				e.finish(order, status, "new turn ended")
			}
			if e.status(head) != queueStatusQueued {
				t.Fatal("omitted receipt must stay queued")
			}
			e.c.step(ctx)
			item := e.c.lookup(head)
			if item.Status != queueStatusRunning || item.PreemptedBy != "" || item.Attempt == old.Attempt {
				t.Fatalf("receipt did not resume regular scheduling: %+v", item)
			}
			// Even when its ID is running again, the old attempt cannot finish it.
			_, err := e.c.report(head, "finished", queueTurnReport{Status: queueReportDone, Attempt: old.Attempt, TurnID: old.TurnID, Tail: "old result"})
			if err != nil || e.c.lookup(head).Revision != item.Revision {
				t.Fatalf("late report affected fresh attempt: %v", err)
			}
		})
	}
}

func TestQueueCompletionPreemptRetriesOldStopAfterWALReplay(t *testing.T) {
	for _, limited := range []bool{false, true} {
		name := "succeeds"
		if limited {
			name = "bounded"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			e := newQCEnv(t, dir)
			ctx := context.Background()
			head := addBatchReadCompletion(t, e, "old", "receipt")
			e.c.step(ctx)
			old := e.c.lookup(head)
			order := e.mustEnqueue("replacement")
			var calls []queueStopRequest
			stop := func(_ context.Context, _ string, req queueStopRequest) error {
				calls = append(calls, req)
				if len(calls) == 1 || limited {
					return errQueueTurnChanged
				}
				return nil
			}
			e.c.stopTurn = stop
			preemptCompletion(t, e, head, order)
			if err := os.Remove(e.c.itemPath(head)); err != nil {
				t.Fatal(err)
			}
			after := newQCEnv(t, dir)
			queued := after.c.lookup(head)
			if queued.Status != queueStatusQueued || queued.PreemptedBy != order ||
				queued.PreemptStopAttempt != old.Attempt || queued.PreemptStopTurnID != old.TurnID ||
				queued.TakeoverStopFailures != 1 || queued.TakeoverStopAccepted {
				t.Fatalf("WAL lost takeover state: %+v", queued)
			}
			after.c.stopTurn = stop
			lane := qcProject + "\x00" + qcKey
			row := queueSession{Project: qcProject, SessionKey: qcKey, State: "busy", ItemID: head, TurnID: "other-turn"}
			after.rows[lane] = row
			after.c.step(ctx)
			if len(calls) != 1 {
				t.Fatal("retry was sent to a different turn")
			}
			row.TurnID = old.TurnID
			after.rows[lane] = row
			for range 6 {
				after.c.step(ctx)
			}
			wantCalls := 2
			if limited {
				wantCalls = takeoverStopRetryLimit
			}
			wantStop := queueStopRequest{ItemID: head, Attempt: old.Attempt, TurnID: old.TurnID, Takeover: true}
			if len(calls) != wantCalls {
				t.Fatalf("stop attempts = %d, want %d", len(calls), wantCalls)
			}
			for _, got := range calls {
				if got != wantStop {
					t.Fatalf("retried the wrong attempt: %+v", got)
				}
			}
			item := after.c.lookup(head)
			if item.Status != queueStatusQueued || len(after.c.items) != 2 || item.TakeoverStopAccepted == limited {
				t.Fatalf("unexpected outcome or wake: %+v", item)
			}
			if limited {
				if item.TakeoverStopFailures != takeoverStopRetryLimit || !strings.Contains(item.History[len(item.History)-1].Note, "retry limit reached") {
					t.Fatalf("retry exhaustion was not persisted: %+v", item)
				}
			} else if item.PreemptStopAttempt != "" || item.PreemptStopTurnID != "" {
				t.Fatalf("acknowledgement left the old stop pending: %+v", item)
			}
			replayed := newQCEnv(t, dir)
			replayed.rows[lane] = row
			replayed.c.stopTurn = stop
			replayed.c.step(ctx)
			if len(calls) != wantCalls {
				t.Fatal("restart resumed a stop that was already accepted or exhausted")
			}
		})
	}
}

func TestQueueCompletionPreemptAdmissionAndIdempotency(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	head := addBatchReadCompletion(t, e, "running", "running receipt")
	pending := addBatchReadCompletion(t, e, "pending", "pending receipt")
	done := addBatchReadCompletion(t, e, "done", "done receipt")
	if _, _, err := e.c.patch(done, queuePatchRequest{State: queueStatusDone, Reason: "handled"}); err != nil {
		t.Fatal(err)
	}
	e.c.step(ctx)
	order := e.mustEnqueue("replacement")
	ended := e.mustEnqueue("ended")
	if _, _, err := e.c.patch(ended, queuePatchRequest{State: queueStatusCancelled, Reason: "ended"}); err != nil {
		t.Fatal(err)
	}
	e.idle(qcProject, "other:session")
	other := e.mustEnqueue("other lane", func(req *queueEnqueueRequest) { req.SessionKey = "other:session" })
	check := func(id string, req queueAppendMatch, want int) string {
		t.Helper()
		_, got, err := e.c.appendOrder(ctx, id, req)
		if got != want || err == nil {
			t.Fatalf("%s %s: HTTP %d %v, want %d error", id, req.Kind, got, err, want)
		}
		return err.Error()
	}
	m := completionTakeover(order)
	plain := m
	plain.SupersededBy, plain.Kind = "", queueAppendSupplement
	check(head, plain, http.StatusNotFound)
	plain.Kind, plain.Replaces = queueAppendReplace, []string{"original"}
	check(head, plain, http.StatusNotFound)
	if got := check(pending, m, http.StatusConflict); got != "只能抢停进行中的回执，待办回执无需抢停，可随新令合并" {
		t.Fatalf("wrong queued receipt message: %s", got)
	}
	if got := check(done, m, http.StatusConflict); got != "只能抢停进行中的回执，当前状态为 完成，不可抢停" {
		t.Fatalf("wrong finished receipt message: %s", got)
	}
	failed := e.mustEnqueue("failed replacement")
	inProgress := e.mustEnqueue("running replacement")
	e.c.mu.Lock()
	failure := e.c.failedItem(e.c.items[failed], "fixture failure")
	running := e.c.items[inProgress].clone()
	running.Status = queueStatusRunning
	err := e.c.commitLocked("fixture replacement states", failure, running)
	e.c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	before := e.c.lookup(head)
	check(head, completionTakeover(failed), http.StatusConflict)
	if got := e.c.lookup(head); got.Status != queueStatusRunning || got.Revision != before.Revision {
		t.Fatalf("unassigned replacement mutated the running receipt: %+v", got)
	}
	check(head, completionTakeover(inProgress), http.StatusConflict)
	check(order, completionTakeover(failed), http.StatusConflict)
	check(head, completionTakeover(pending), http.StatusNotFound)
	check(head, completionTakeover(other), http.StatusConflict)
	check(head, completionTakeover(ended), http.StatusConflict)
	m.Executor = *e.c.lookup(head).Executor
	m.Line, m.Batch = "no order", "disallow match"
	check("", m, http.StatusNotFound)
	e.c.disableAppend = true
	check(head, m, http.StatusConflict)
	e.c.disableAppend, e.c.disableTakeover = false, true
	check(head, m, http.StatusConflict)
	e.c.disableTakeover = false
	first := preemptCompletion(t, e, head, order)
	rev := e.c.lookup(head).Revision
	second := preemptCompletion(t, e, head, order)
	if first.Number != second.Number || first.Attempt != second.Attempt || e.c.lookup(head).Revision != rev {
		t.Fatalf("repeated request changed the record: %+v %+v", first, second)
	}
	m.Prompt = "different payload"
	check(head, m, http.StatusConflict)
}

func TestQueueCompletionPreemptWinsAgainstInFlightDispatch(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	head := addBatchReadCompletion(t, e, "in-flight", "old receipt")
	order := e.mustEnqueue("replacement")
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	original := e.c.startTurn
	e.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
		if req.ItemID == head {
			close(started)
			<-release
		}
		return original(ctx, instance, req)
	}
	stopStarted := make(chan queueStopRequest, 1)
	releaseStop := make(chan struct{})
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		stopStarted <- req
		<-releaseStop
		return nil
	}
	go func() {
		defer close(finished)
		e.c.step(ctx)
	}()
	t.Cleanup(func() {
		for _, gate := range []chan struct{}{release, releaseStop} {
			select {
			case <-gate:
			default:
				close(gate)
			}
		}
		<-finished
	})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("start RPC not observed")
	}
	prior := e.c.lookup(head)
	preemptCompletion(t, e, head, order)
	e.c.step(ctx) // The fleet still appears idle during the old start RPC.
	if len(e.sentIDs()) != 0 {
		t.Fatalf("replacement dispatched before the old start resolved: %v", e.sentIDs())
	}
	close(release)
	var stopped queueStopRequest
	select {
	case stopped = <-stopStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("stop RPC did not follow the start acknowledgement")
	}
	e.c.mu.Lock()
	claimed := e.c.takeoverStops[head] && !e.c.inflight[head]
	e.c.mu.Unlock()
	e.idle(qcProject, qcKey) // Reproduce an idle-looking fleet while stop is outstanding.
	e.c.step(ctx)
	if !claimed || !slices.Equal(e.sentIDs(), []string{head}) {
		t.Fatalf("old start handed off without a reservation: claimed=%v dispatches=%v", claimed, e.sentIDs())
	}
	close(releaseStop)
	<-finished
	if stopped.ItemID != head || stopped.Attempt != prior.Attempt || stopped.TurnID == "" || !stopped.Takeover {
		t.Fatalf("in-flight turn was not stopped after its acknowledgement: %+v", stopped)
	}
	if !e.c.lookup(head).TakeoverStopAccepted {
		t.Fatal("in-flight stop acknowledgement was not persisted")
	}
	e.c.step(ctx)
	e.finish(order, queueReportDone, "replacement read the receipt")
	if e.status(head) != queueStatusDone {
		t.Fatal("in-flight receipt did not settle with its replacement")
	}
}

func TestQueueCompletionPreemptOrdersInterleavedReplacements(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	a := addBatchReadCompletion(t, e, "a", "receipt A")
	oa := e.mustEnqueue("order A")
	b := addBatchReadCompletion(t, e, "b", "receipt B")
	higher := e.mustEnqueue("other", func(req *queueEnqueueRequest) { req.Priority = "P1" })
	ob := e.mustEnqueue("order B")
	c := addBatchReadCompletion(t, e, "c", "receipt C")
	oc := e.mustEnqueue("order C", func(req *queueEnqueueRequest) { req.Priority = "P3" })
	e.c.mu.Lock()
	for _, pair := range [][2]string{{a, oa}, {b, ob}, {c, oc}} {
		item := e.c.items[pair[0]].clone()
		item.PreemptedBy = pair[1]
		if err := e.c.commitLocked("fixture displaced receipt", item); err != nil {
			e.c.mu.Unlock()
			t.Fatal(err)
		}
	}
	var ids []string
	for _, item := range e.c.laneOrderLocked(e.c.items[a].lane()) {
		ids = append(ids, item.ID)
	}
	e.c.mu.Unlock()
	want := []string{higher, oa, ob, oc, a, b, c}
	if !slices.Equal(ids, want) {
		t.Fatalf("interleaved replacement order = %v, want %v", ids, want)
	}
	e.c.step(context.Background())
	if !slices.Equal(e.sentIDs(), []string{higher}) || len(e.c.lookup(higher).CoalescedCompletions) != 3 {
		t.Fatal("P1 should dispatch first and read the displaced receipts")
	}
}

func TestQueueCompletionPreemptLateStopCannotInvalidateOfferedReceipt(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	head := addBatchReadCompletion(t, e, "stop pending", "receipt")
	e.c.step(ctx)
	order := e.mustEnqueue("replacement")
	preemptCompletion(t, e, head, order) // The stop transport is temporarily unavailable.
	pending := e.c.lookup(head)
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	if e.status(order) != queueStatusRunning || len(e.c.lookup(order).CoalescedCompletions) != 1 {
		t.Fatal("the replacement should offer the requeued receipt")
	}
	calls := 0
	e.c.stopTurn = func(context.Context, string, queueStopRequest) error {
		calls++
		return nil
	}
	e.c.mu.Lock()
	row := queueSession{Project: qcProject, SessionKey: qcKey, ItemID: head, TurnID: pending.PreemptStopTurnID}
	retry := e.c.takeoverStopFromViewLocked(pending, queueView{Reachable: true, Sessions: []queueSession{row}})
	instance, stop, claimed := e.c.claimTakeoverStopLocked(ctx, pending)
	e.c.mu.Unlock()
	if retry != nil {
		t.Fatal("fleet reconciliation proposed an old stop during a new turn")
	}
	if claimed {
		e.c.runTakeoverStop(ctx, instance, stop)
	}
	if claimed || calls != 0 || e.c.lookup(head).Revision != pending.Revision {
		t.Fatal("old stop modified a receipt already offered by a running turn")
	}
	e.finish(order, queueReportDone, "receipt was read")
	if e.status(head) != queueStatusDone {
		t.Fatal("offered receipt did not settle with the replacement")
	}
}

func TestQueueCompletionPreemptRetryClaimsBeforeDispatch(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := addBatchReadCompletion(t, e, "retry reservation", "receipt")
	e.c.step(ctx)
	old := e.c.lookup(id)
	replacement := e.mustEnqueue("replacement")
	preemptCompletion(t, e, id, replacement)
	// The fleet still identifies the old turn while reporting the lane idle.
	e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle", ItemID: id, TurnID: old.TurnID}
	var call queueStopRequest
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		call = req
		return nil
	}
	e.c.step(ctx)
	if !slices.Equal(e.sentIDs(), []string{id}) || call.Attempt != old.Attempt || call.TurnID != old.TurnID {
		t.Fatalf("replacement won the stop race: dispatches=%v stop=%+v", e.sentIDs(), call)
	}
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	if !slices.Equal(e.sentIDs(), []string{id, replacement}) {
		t.Fatalf("replacement was not released after stop: %v", e.sentIDs())
	}
}

func TestQueueCompletionPreemptCanStopSecondAttempt(t *testing.T) {
	for _, exhaust := range []bool{false, true} {
		name := "first stop accepted"
		if exhaust {
			name = "first stop exhausted"
		}
		t.Run(name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			id := addBatchReadCompletion(t, e, "twice", "receipt")
			start := e.c.startTurn
			e.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
				report, code, err := start(ctx, instance, req)
				if err == nil && req.ItemID == id {
					report.TurnID = "turn-" + req.Attempt
				}
				return report, code, err
			}
			e.c.disableQueueBrief = true // Leave the receipt for its own next turn.
			e.c.step(ctx)
			old := e.c.lookup(id)
			firstOrder := e.mustEnqueue("first replacement")
			var calls []queueStopRequest
			e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
				calls = append(calls, req)
				if exhaust && req.Attempt == old.Attempt {
					return errQueueTurnChanged
				}
				return nil
			}
			preemptCompletion(t, e, id, firstOrder)
			if exhaust {
				e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "busy", ItemID: id, TurnID: old.TurnID}
				for range takeoverStopRetryLimit {
					e.c.step(ctx)
				}
				if got := e.c.lookup(id); got.TakeoverStopFailures != takeoverStopRetryLimit || got.LastError != takeoverStopLimitError {
					t.Fatalf("first stop should have exhausted retries: %+v", got)
				}
			}
			e.idle(qcProject, qcKey)
			e.c.step(ctx)
			e.finish(firstOrder, queueReportDone, "first order done")
			e.c.step(ctx)
			again := e.c.lookup(id)
			if again.Status != queueStatusRunning || again.Attempt == old.Attempt || again.TurnID == old.TurnID ||
				again.TakeoverStopFailures != 0 || again.LastError != "" {
				t.Fatalf("second dispatch carried old stop state: %+v", again)
			}
			nextOrder := e.mustEnqueue("second replacement")
			req := completionTakeover(nextOrder)
			req.Key = "second-takeover"
			before := len(calls)
			if _, code, err := e.c.appendOrder(ctx, id, req); code != http.StatusOK || err != nil {
				t.Fatalf("second takeover: HTTP %d %v", code, err)
			}
			want := queueStopRequest{ItemID: id, Attempt: again.Attempt, TurnID: again.TurnID, Takeover: true}
			if len(calls) != before+1 || calls[before] != want {
				t.Fatalf("second takeover did not use the new turn: %+v", calls)
			}
			if got := e.c.lookup(id); !got.TakeoverStopAccepted || got.LastError != "" || len(got.Steers) != 2 {
				t.Fatalf("second stop did not complete cleanly: %+v", got)
			}
		})
	}
}

func TestQueueCompletionPreemptOldKeyReplaysAfterRedispatchAndDone(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := addBatchReadCompletion(t, e, "key", "receipt")
	e.c.step(ctx)
	firstOrder := e.mustEnqueue("first replacement")
	original := completionTakeover(firstOrder)
	var calls []queueStopRequest
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		calls = append(calls, req)
		return nil
	}
	first := preemptCompletion(t, e, id, firstOrder)
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	e.finish(firstOrder, queueReportFailed, "retry the receipt")
	e.c.step(ctx)
	retry := func(state string) {
		t.Helper()
		item := e.c.lookup(id)
		if item.Status != state {
			t.Fatalf("expected %s, got %+v", state, item)
		}
		got, code, err := e.c.appendOrder(ctx, id, original)
		if code != http.StatusOK || err != nil || !reflect.DeepEqual(got, first) || e.c.lookup(id).Revision != item.Revision {
			t.Fatalf("old key changed %s receipt or response: HTTP %d %+v %v", state, code, got, err)
		}
		changed := original
		changed.Prompt = "different intent"
		if _, code, err := e.c.appendOrder(ctx, id, changed); code != http.StatusConflict || err == nil {
			t.Fatalf("different payload reused old key: HTTP %d %v", code, err)
		}
	}
	retry(queueStatusRunning)
	second := e.c.lookup(id)
	if second.TakeoverStopAccepted || second.TakeoverStopFailures != 0 || second.PreemptStopAttempt != "" {
		t.Fatalf("redispatch preserved an old stop reservation: %+v", second)
	}

	secondOrder := e.mustEnqueue("second replacement")
	next := completionTakeover(secondOrder)
	next.Key = "second-takeover"
	if _, code, err := e.c.appendOrder(ctx, id, next); code != http.StatusOK || err != nil {
		t.Fatalf("second takeover: HTTP %d %v", code, err)
	}
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	e.finish(secondOrder, queueReportDone, "receipt processed")
	want := queueStopRequest{ItemID: id, Attempt: second.Attempt, TurnID: second.TurnID, Takeover: true}
	if len(calls) != 2 || calls[0].Attempt == second.Attempt || calls[1] != want {
		t.Fatalf("expected a stop for the second attempt, got %+v", calls)
	}
	item := e.c.lookup(id)
	if item.Result != queueResultDelivered || item.History[len(item.History)-1].Note != "coalesced with "+secondOrder {
		t.Fatalf("second order did not settle the receipt: %+v", item)
	}
	wal, err := os.ReadFile(e.c.eventsPath())
	if err != nil {
		t.Fatal(err)
	}
	records := strings.Split(strings.TrimSpace(string(wal)), "\n")
	var finish queueStoreEvent
	if err := json.Unmarshal([]byte(records[len(records)-1]), &finish); err != nil || len(finish.Changes) != 2 {
		t.Fatalf("expected one transaction for replacement and receipt: %+v, %v", finish.Changes, err)
	}
	retry(queueStatusDone)
}

func TestQueueCompletionPreemptStartErrorWakesScheduler(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
	}{
		{"explicit rejection", http.StatusConflict},
		{"unknown transport outcome", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			id := addBatchReadCompletion(t, e, "start rejected", "receipt")
			order := e.mustEnqueue("replacement")
			original := e.c.startTurn
			e.c.startTurn = func(ctx context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
				if req.ItemID != id {
					return original(ctx, instance, req)
				}
				preemptCompletion(t, e, id, order)
				// Ignore earlier enqueue and takeover notifications.
				select {
				case <-e.c.kick:
				default:
				}
				return queueTurnReport{}, tc.code, errors.New("start response failed")
			}
			e.c.step(ctx)
			item := e.c.lookup(id)
			if (item.PreemptStopAttempt == "") != (tc.code != 0) || item.PreemptedBy != order {
				t.Fatalf("wrong old stop state after start result: %+v", item)
			}
			select {
			case <-e.c.kick:
			default:
				t.Fatal("scheduler was not woken after start error")
			}
			e.c.step(ctx)
			if !slices.Equal(e.sentIDs(), []string{order}) {
				t.Fatalf("replacement did not start: %v", e.sentIDs())
			}
		})
	}
}

func TestQueueCompletionPreemptAppendKeepsLaneUntilStopReturns(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := addBatchReadCompletion(t, e, "append claim", "receipt")
	e.c.step(ctx)
	order := e.mustEnqueue("replacement")
	started, release := make(chan queueStopRequest, 1), make(chan struct{})
	result := make(chan error, 1)
	completed := make(chan struct{})
	e.c.stopTurn = func(_ context.Context, _ string, req queueStopRequest) error {
		started <- req
		<-release
		return nil
	}
	go func() {
		defer close(completed)
		_, _, err := e.c.appendOrder(ctx, id, completionTakeover(order))
		result <- err
	}()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		<-completed
	})
	select {
	case req := <-started:
		if req.ItemID != id || !req.Takeover {
			t.Fatalf("wrong stop request: %+v", req)
		}
	case err := <-result:
		t.Fatalf("append returned before requesting stop: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("stop request was not observed")
	}
	e.c.mu.Lock()
	claimed := e.c.takeoverStops[id]
	e.c.mu.Unlock()
	e.idle(qcProject, qcKey)
	e.c.step(ctx)
	if !claimed || !slices.Equal(e.sentIDs(), []string{id}) {
		t.Fatalf("append did not reserve lane through stop: claimed=%v dispatches=%v", claimed, e.sentIDs())
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	e.c.step(ctx)
	e.finish(order, queueReportDone, "replacement read the receipt")
	if e.status(id) != queueStatusDone {
		t.Fatal("receipt did not settle with the replacement")
	}
}

func TestQueueCompletionPreemptUndispatchableReplacementDoesNotHoldReceipt(t *testing.T) {
	for _, reason := range []string{"retry held", "dependency pending"} {
		t.Run(reason, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			ctx := context.Background()
			id := addBatchReadCompletion(t, e, "blocked replacement", "receipt")
			e.c.step(ctx)
			dependency := e.mustEnqueue("unresolved dependency", func(req *queueEnqueueRequest) {
				req.SessionKey = qcSrcKey
			})
			order := e.mustEnqueue("replacement")
			e.c.mu.Lock()
			next := e.c.items[order].clone()
			if reason == "retry held" {
				next.RetryHeld = true
			} else {
				next.WaitsOn = &queueWaits{IDs: []string{dependency}}
			}
			err := e.c.commitLocked("fixture unavailable replacement", next)
			e.c.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			preemptCompletion(t, e, id, order)
			e.c.mu.Lock()
			laneOrder := e.c.laneOrderLocked(e.c.items[id].lane())
			e.c.mu.Unlock()
			if len(laneOrder) != 2 || laneOrder[0].ID != id {
				t.Fatalf("undispatchable order ranked ahead of receipt: %+v", laneOrder)
			}
			e.idle(qcProject, qcKey)
			e.c.step(ctx)
			if e.status(id) != queueStatusRunning || e.status(order) != queueStatusQueued {
				t.Fatal("the receipt did not resume while the replacement remained unavailable")
			}
		})
	}
}

package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestQueueAlwaysWakesSourceForBlockedOrFailed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		report queueTurnReport
	}{
		{"blocked", queueTurnReport{Status: queueReportDone, FirstLine: "【阻塞】需要确认", Tail: "【阻塞】需要确认"}},
		{"failed", queueTurnReport{Status: queueReportFailed, Reason: "executor failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			id := e.mustEnqueue(tc.name, func(req *queueEnqueueRequest) {
				withWake(req)
				req.WakeSourceOnFinish = false
			})
			e.c.step(context.Background())
			if status, err := e.c.report(id, "finished", tc.report); err != nil || status != http.StatusOK {
				t.Fatalf("report = %d, %v", status, err)
			}
			wakes := e.completions()
			if len(wakes) != 1 || wakes[0].Executor.SessionKey != qcSrcKey || !strings.Contains(wakes[0].Prompt, id) {
				t.Fatalf("source wake = %+v", wakes)
			}
		})
	}
}

func TestQueueValidatesWaitsOnWrites(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	first := e.mustEnqueue("first")
	second := e.mustEnqueue("second", func(req *queueEnqueueRequest) { req.WaitsOn = &queueWaits{IDs: []string{first}} })
	third := e.mustEnqueue("third", func(req *queueEnqueueRequest) { req.WaitsOn = &queueWaits{IDs: []string{second}} })
	cancelled := e.mustEnqueue("cancelled")
	requireQueuePatch(t, e.c, cancelled, setQueueState(queueStatusCancelled, "obsolete"), http.StatusOK)
	for _, tc := range []struct {
		name     string
		wait     *queueWaits
		enqueue  bool
		contains string
	}{
		{"unknown", &queueWaits{IDs: []string{"q_missing"}}, true, "does not exist"},
		{"self", &queueWaits{IDs: []string{first}}, false, "cannot wait on itself"},
		{"two item cycle", &queueWaits{IDs: []string{second}}, false, "dependency cycle"},
		{"transitive cycle", &queueWaits{IDs: []string{third}}, false, "dependency cycle"},
		{"cancelled", &queueWaits{IDs: []string{cancelled}}, true, "is cancelled"},
		{"prose", &queueWaits{Text: "等用户批准"}, true, "must contain item IDs"},
		{"scalar ID", &queueWaits{Text: second}, true, "must contain item IDs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.wait)
			if err != nil {
				t.Fatal(err)
			}
			if _, status, err := e.c.patch(first, queuePatchRequest{WaitsOn: raw}); status != http.StatusBadRequest ||
				err == nil || !strings.Contains(err.Error(), tc.contains) {
				t.Fatalf("patch = %d, %v; want 400 containing %q", status, err, tc.contains)
			}
			if tc.enqueue {
				req := queueEnqueueRequest{IdempotencyKey: "validation-" + tc.name, Title: tc.name, WaitsOn: tc.wait}
				if _, status, err := e.c.enqueue(req); status != http.StatusBadRequest ||
					err == nil || !strings.Contains(err.Error(), tc.contains) {
					t.Fatalf("enqueue = %d, %v; want 400 containing %q", status, err, tc.contains)
				}
			}
		})
	}
	if waits := e.c.lookup(first).WaitsOn; waits != nil {
		t.Fatalf("invalid patch updated waits_on: %+v", waits)
	}
	if deps := (&queueWaits{Text: second}).dependencies(); len(deps) != 0 {
		t.Fatalf("scalar explanation became an edge: %v", deps)
	}
}

func TestQueueCancellingDependencyPersistsErrorsAndWakes(t *testing.T) {
	dir := t.TempDir()
	e := newQCEnv(t, dir)
	target := e.mustEnqueue("dependency")
	explicit := e.mustEnqueue("explicit", func(req *queueEnqueueRequest) {
		withWake(req)
		req.WakeSourceOnFinish = false
		req.WaitsOn = &queueWaits{IDs: []string{target}}
	})
	owner := e.mustEnqueue("owner", func(req *queueEnqueueRequest) {
		req.Owner = qcSrcKey
		req.WaitsOn = &queueWaits{IDs: []string{target}}
	})
	unrelated := e.mustEnqueue("unrelated")
	if _, code, err := e.c.cancel(target, "obsolete"); code != http.StatusOK || err != nil {
		t.Fatalf("cancel = %d, %v", code, err)
	}
	restarted := newQCEnv(t, dir)
	for _, id := range []string{explicit, owner} {
		item := restarted.c.lookup(id)
		if item.Status != queueStatusQueued || item.LastError != "依赖 "+target+" 已取消" {
			t.Fatalf("dependency error after restart: %+v", item)
		}
	}
	if it := restarted.c.lookup(unrelated); it.LastError != "" {
		t.Fatalf("unrelated item changed: %+v", it)
	}
	wakes := restarted.completions()
	if len(wakes) != 2 || wakes[0].Seq == wakes[1].Seq {
		t.Fatalf("expected two distinct durable wakes: %+v", wakes)
	}
	for _, wake := range wakes {
		if wake.Executor.SessionKey != qcSrcKey || !strings.Contains(wake.Prompt, target) {
			t.Fatalf("wrong cancellation wake: %+v", wake)
		}
	}
	restarted.c.step(context.Background())
	for _, id := range restarted.sentIDs() {
		if id == explicit || id == owner {
			t.Fatalf("dispatched item with cancelled dependency: %s", id)
		}
	}
}

func TestQueueBottleneckTraversalIgnoresLegacyCycle(t *testing.T) {
	graph := map[string][]string{"a": {"b"}, "b": {"a", "c"}, "c": {"a"}}
	if got := strings.Join(queueDependents("a", graph), ","); got != "b,c" {
		t.Fatalf("reachable dependents = %s", got)
	}
}

func TestQueueBoardListHistoryAndTerminalCutoff(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	oldPending := e.mustEnqueue("old-pending")
	oldDone := e.mustEnqueue("old-done")
	requireQueuePatch(t, e.c, oldDone, setQueueState(queueStatusDone, "proof"), http.StatusOK)
	e.advance(25 * time.Hour)
	recent := e.mustEnqueue("recent-cancel")
	requireQueuePatch(t, e.c, recent, setQueueState(queueStatusCancelled, "reason"), http.StatusOK)
	mux := http.NewServeMux()
	e.c.register(mux)
	query := "?terminal_since=" + e.c.now().Add(-24*time.Hour).UTC().Format(time.RFC3339)
	get := func(path string) string {
		t.Helper()
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, httptest.NewRequest(http.MethodGet, path, nil))
		if res.Code != http.StatusOK {
			t.Fatalf("%s returned %d: %s", path, res.Code, res.Body)
		}
		return res.Body.String()
	}
	body := get("/v1/queue/items" + query)
	if strings.Contains(body, `"history"`) || strings.Contains(body, oldDone) ||
		!strings.Contains(body, oldPending) || !strings.Contains(body, recent) {
		t.Fatalf("summary list = %s", body)
	}
	if legacy := get("/v1/queue/items"); !strings.Contains(legacy, oldDone) {
		t.Fatalf("unfiltered list lost older items: %s", legacy)
	}
	if summaryHistory := get("/v1/queue/items" + query + "&include=history"); strings.Contains(summaryHistory, `"history":[{`) {
		t.Fatalf("default summary view leaked history: %s", summaryHistory)
	}
	for _, path := range []string{"/v1/queue/items" + query + "&view=full&include=history", "/v1/queue/items/" + oldDone} {
		if full := get(path); !strings.Contains(full, `"history":[{`) {
			t.Fatalf("expected full history for %s: %s", path, full)
		}
	}
}

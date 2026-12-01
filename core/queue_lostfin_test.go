package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 11-30: a turn judged lost (executor slow/unreachable) that later reports
// done must be accepted and wake the source, not stay an orphaned 待办.
func TestQueueLateDoneAfterLostFinish(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	id := e.mustEnqueue("LATE", withSourceNoWake) // no wake flag: the late receipt is still owed
	e.c.step(ctx)
	attempt := e.c.lookup(id).Attempt
	if attempt == "" || e.status(id) != queueStatusRunning {
		t.Fatalf("precondition: %+v", e.c.lookup(id))
	}
	e.idle(qcProject, qcKey) // snapshot no longer shows the item
	e.advance(1)
	e.c.step(ctx)
	got := e.c.lookup(id)
	if got.Status != queueStatusQueued || !strings.HasPrefix(got.LastError, "lost-finish") || got.Executor != nil {
		t.Fatalf("want lost-finish, got %s/%q", got.Status, got.LastError)
	}
	before := len(e.completions())
	if strings.Contains(queueCompletionPrompt(got), "不要重派") == false {
		t.Fatalf("lost-finish receipt lacks do-not-redispatch hint: %s", queueCompletionPrompt(got))
	}
	// A report from another attempt is still ignored.
	if code, _ := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Attempt: "other"}); code != http.StatusOK {
		t.Fatalf("stale report HTTP %d", code)
	}
	if e.status(id) != queueStatusQueued {
		t.Fatalf("foreign attempt changed state: %s", e.status(id))
	}
	if code, err := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Attempt: attempt, Tail: "真的做完了"}); code != http.StatusOK {
		t.Fatalf("late report HTTP %d %v", code, err)
	}
	got = e.c.lookup(id)
	if got.Status != queueStatusDone || got.Result != queueResultDelivered || got.LastError != "" || got.Tail != "真的做完了" || got.Executor == nil {
		t.Fatalf("late done not accepted: %+v", got)
	}
	if n := len(e.completions()); n != before+1 {
		t.Fatalf("late done did not wake source: %d -> %d", before, n)
	}
	// A late blocked report keeps its classification.
	idb := e.mustEnqueue("LATEB", withSourceNoWake)
	e.c.step(ctx)
	ab := e.c.lookup(idb).Attempt
	e.idle(qcProject, qcKey)
	e.advance(1)
	e.c.step(ctx)
	e.c.report(idb, "finished", queueTurnReport{Status: queueReportDone, Attempt: ab, FirstLine: "【阻塞】等 X", Tail: "【阻塞】等 X"})
	if b := e.c.lookup(idb); b.Result != queueResultBlocked || b.WaitsOn == nil {
		t.Fatalf("late blocked = %s %+v", b.Result, b.WaitsOn)
	}
	// A failed late report stays ignored (source was already told).
	id2 := e.mustEnqueue("LATE2", withWake)
	e.c.step(ctx)
	a2 := e.c.lookup(id2).Attempt
	e.idle(qcProject, qcKey)
	e.advance(1)
	e.c.step(ctx)
	e.c.report(id2, "finished", queueTurnReport{Status: queueReportFailed, Attempt: a2})
	if e.status(id2) != queueStatusQueued {
		t.Fatalf("late failure changed state: %s", e.status(id2))
	}
}

func TestQueueDoneWithWarningKeepsEvidence(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("WARN", withSourceNoWake) // no wake flag: a warning still reaches the source
	e.c.step(context.Background())
	if code, err := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Tail: "executor result", Reason: "delivery_unconfirmed"}); code != http.StatusOK {
		t.Fatalf("HTTP %d %v", code, err)
	}
	got := e.c.lookup(id)
	if got.Status != queueStatusDone || got.Evidence[len(got.Evidence)-1] != "警告：delivery_unconfirmed" {
		t.Fatalf("done-with-warning = %s %v", got.Status, got.Evidence)
	}
	cs := e.completions()
	if len(cs) != 1 || !strings.Contains(cs[0].Prompt, "警告：delivery_unconfirmed") {
		t.Fatalf("warning receipt missing: %d", len(cs))
	}
}

func TestQueueSessionsGzip(t *testing.T) {
	rows := make([]queueSession, 300)
	for i := range rows {
		rows[i] = queueSession{Project: "p", SessionKey: strings.Repeat("k", 60), State: "idle"}
	}
	var encoding string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queueJSONMaybeGzip(w, r, rows)
	}))
	defer srv.Close()
	client := srv.Client()
	client.Transport = &recordingTransport{base: client.Transport, encoding: &encoding}
	p := &queueRemote{"x", srv.URL, client}
	got, _, err := p.fetchSessions(context.Background())
	if err != nil || len(got) != 300 || got[0].Instance != "x" {
		t.Fatalf("fetch: %v %d", err, len(got))
	}
	if encoding != "gzip" {
		t.Fatalf("response not gzip: %q", encoding)
	}
	// Plain clients still get JSON.
	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	req.Header.Set("Accept-Encoding", "identity")
	res, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || res.Header.Get("Content-Encoding") != "" {
		t.Fatalf("identity request: %v %q", err, res.Header.Get("Content-Encoding"))
	}
	res.Body.Close()
}

type recordingTransport struct {
	base     http.RoundTripper
	encoding *string
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := r.base.RoundTrip(req)
	if err == nil {
		// Go's transport strips Content-Encoding after transparent decode and sets Uncompressed.
		if res.Uncompressed {
			*r.encoding = "gzip"
		}
	}
	return res, err
}

func withSourceNoWake(r *queueEnqueueRequest) {
	withWake(r)
	r.WakeSourceOnFinish = false
}

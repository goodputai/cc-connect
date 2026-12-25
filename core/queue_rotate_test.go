package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func relayAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func relayFleet(t *testing.T, local, remote *Engine) (string, *APIServer, *APIServer) {
	t.Helper()
	executor := &APIServer{engines: map[string]*Engine{"rotation": remote}}
	center := &APIServer{engines: map[string]*Engine{"rotation": local}}
	nodeAddr := relayAddress(t)
	if err := executor.StartQueueExecutor(QueueExecutorConfig{Address: nodeAddr, Instance: "remote", CenterURL: "http://127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(executor.Stop)
	addr := relayAddress(t)
	if err := center.StartQueueCenter(QueueCenterConfig{Address: addr, Instance: "local", Peers: []QueuePeerConfig{{Name: "remote", URL: "http://" + nodeAddr}}}, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(center.Stop)
	return "http://" + addr, center, executor
}

func fleetRequest(instance string) fleetRotateRequest {
	return fleetRotateRequest{Instance: instance, queueRotateRequest: RotateRequest{Project: "rotation", SessionKey: relayKey, RequestID: "test-rotate", Handoff: "handoff", Lazy: true}}
}

func postRotation(t *testing.T, endpoint string, payload any, want int) RotationOperation {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	client := http.Client{Timeout: 50 * time.Second}
	res, err := client.Post(endpoint, "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != want {
		t.Fatalf("want %d got %d %s %v", want, res.StatusCode, body, err)
	}
	var op RotationOperation
	if want < 300 {
		if err = json.Unmarshal(body, &op); err != nil {
			t.Fatal(err)
		}
	}
	return op
}

func TestFleetRotate_LocalAndRemoteIdleAndBusy(t *testing.T) {
	local, la, lp := relayEngine(t, "")
	remote, ra, rp := relayEngine(t, "")
	url, center, _ := relayFleet(t, local, remote)
	for _, tc := range []struct {
		name string
		e    *Engine
		a    *rotAgent
		p    *rotColdPlatform
	}{{"local", local, la, lp}, {"remote", remote, ra, rp}} {
		req := fleetRequest(tc.name)
		op := postRotation(t, url+"/v1/fleet/rotate", req, 200)
		if op.Status != "SWITCHED" || op.TargetID != tc.e.sessions.LookupActive(relayKey).ID {
			t.Fatal(op)
		}
		tc.e.ReceiveMessage(tc.p, &Message{SessionKey: relayKey, Platform: "test", Content: "work", ReplyCtx: "chat"})
		rotWait(t, func() bool { return tc.a.at(0) != nil && len(tc.a.at(0).sent()) == 1 })
		req.RequestID = "scheduled"
		req.ExpectedSessionID = op.TargetID
		scheduled := postRotation(t, url+"/v1/fleet/rotate", req, 202)
		if scheduled.Status != "SCHEDULED" {
			t.Fatal(scheduled)
		}
		tc.a.at(0).events <- Event{Type: EventResult, Done: true, Content: "finished"}
		rotWait(t, func() bool { s := tc.e.sessions.LookupActive(relayKey); return s.ID == scheduled.TargetID && !s.Busy() })
		target := queueSource{Instance: tc.name, Project: "rotation", SessionKey: relayKey}
		op, status, err := center.queueCenter.rotateTarget(t.Context(), target, "wake-rot-real", "receipt")
		if err != nil || status != 200 || op.Status != "SWITCHED" {
			t.Fatal(op, status, err)
		}
		rotWait(t, func() bool { return !tc.e.sessions.LookupActive(relayKey).Busy() })
	}
}

func TestFleetRotate_OmittedExpectedID_IdempotentRetryAfterCommit(t *testing.T) {
	e, _, _ := relayEngine(t, "")
	url, _, _ := relayFleet(t, e, e)
	req := fleetRequest("remote")
	endpoint := url + "/v1/fleet/rotate"
	op := postRotation(t, endpoint, req, 200)
	if again := postRotation(t, endpoint, req, 200); again.Status != "SWITCHED" || again.TargetID != op.TargetID || again.TargetID == op.SourceID {
		t.Fatal(again)
	}
	for _, mutate := range []func(*fleetRotateRequest){func(r *fleetRotateRequest) { r.Handoff += "!" }, func(r *fleetRotateRequest) { r.Name = "other" }, func(r *fleetRotateRequest) { r.Lazy = false }, func(r *fleetRotateRequest) { r.SessionKey = "other" }} {
		changed := req
		mutate(&changed)
		postRotation(t, endpoint, changed, 409)
	}
	if e.sessions.LookupActive(relayKey).ID != op.TargetID {
		t.Fatal("retry rotated again")
	}
}

func TestFleetRotate_LongIdleRotationExceeds10sWriteTimeout(t *testing.T) {
	e, a, _ := relayEngine(t, "")
	gate := make(chan struct{})
	a.candidateGate, a.gateFirst = gate, true
	url, _, _ := relayFleet(t, e, e)
	req := fleetRequest("remote")
	req.Lazy = false
	start := time.Now()
	time.AfterFunc(12*time.Second, func() { close(gate) })
	op := postRotation(t, url+"/v1/fleet/rotate", req, 200)
	if time.Since(start) < 11*time.Second || op.Status != "SWITCHED" {
		t.Fatal(op)
	}
	rotWait(t, func() bool { return len(a.at(0).sent()) == 1 })
	a.at(0).events <- Event{Type: EventResult, Done: true, Content: "ok"}
	rotWait(t, func() bool { return !e.sessions.LookupActive(relayKey).Busy() })
}

func TestFleetRotate_ErrorPropagation(t *testing.T) {
	e, _, _ := relayEngine(t, "")
	url, _, node := relayFleet(t, e, e)
	for _, tc := range []struct {
		status int
		change func(*fleetRotateRequest)
	}{
		{404, func(r *fleetRotateRequest) { r.Instance = "unknown" }},
		{404, func(r *fleetRotateRequest) { r.Project = "unknown" }},
		{404, func(r *fleetRotateRequest) { r.SessionKey = "unknown" }},
		{409, func(r *fleetRotateRequest) { r.ExpectedSessionID = "wrong" }},
		{409, func(r *fleetRotateRequest) { r.ExpectedScope = "stale-scope" }},
		{409, func(r *fleetRotateRequest) { r.ExpectedSessionID = e.sessions.LookupActive(relayKey).ID; r.ExpectedScope = "stale-scope" }},
		{400, func(r *fleetRotateRequest) { r.Handoff = " " }},
		{400, func(r *fleetRotateRequest) { r.Handoff = strings.Repeat("a", 65537) }},
		{400, func(r *fleetRotateRequest) { r.RequestID = "" }},
		{400, func(r *fleetRotateRequest) { r.Instance = "" }},
	} {
		req := fleetRequest("remote")
		tc.change(&req)
		postRotation(t, url+"/v1/fleet/rotate", req, tc.status)
	}
	postRotation(t, url+"/v1/queue/items", queueEnqueueRequest{IdempotencyKey: "invalid", WakeSourceRotate: true, Instance: "local", Project: "rotation", SessionKey: relayKey, Prompt: "work"}, 400)
	// Explicit matching expected_scope succeeds.
	validScopeReq := fleetRequest("remote")
	validScopeReq.RequestID = "valid-scope"
	validScopeReq.ExpectedScope = e.sessions.RotationScope()
	if op := postRotation(t, url+"/v1/fleet/rotate", validScopeReq, 200); op.Status != "SWITCHED" {
		t.Fatal(op)
	}
	// Unknown fields and trailing JSON must be rejected with 400.
	baseRaw, err := json.Marshal(fleetRequest("remote"))
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{
		`{"unknown_field":true,` + string(baseRaw[1:]),
		string(baseRaw) + `{"extra":1}`,
		string(baseRaw) + ` 123`,
	} {
		resp, err := http.Post(url+"/v1/fleet/rotate", "application/json", strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Fatalf("expected 400 for payload %q, got %d", raw, resp.StatusCode)
		}
	}
	node.Stop()
	postRotation(t, url+"/v1/fleet/rotate", fleetRequest("remote"), 503)
}

func TestFleetRotate_ConcurrentOmittedExpectedID_NoSpurious409(t *testing.T) {
	e, _, _ := relayEngine(t, "")
	url, _, _ := relayFleet(t, e, e)
	endpoint := url + "/v1/fleet/rotate"
	for round := 0; round < 10; round++ {
		req := fleetRequest("local")
		req.RequestID = fmt.Sprintf("concurrent-omit-%d", round)
		req.ExpectedSessionID = ""
		body, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		type outcome struct {
			status int
			op     RotationOperation
			body   string
			err    error
		}
		results := make([]outcome, 2)
		var wg sync.WaitGroup
		for i := range results {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				resp, err := http.Post(endpoint, "application/json", bytes.NewReader(body))
				if err != nil {
					results[idx].err = err
					return
				}
				defer resp.Body.Close()
				raw, _ := io.ReadAll(resp.Body)
				results[idx].status = resp.StatusCode
				results[idx].body = string(raw)
				_ = json.Unmarshal(raw, &results[idx].op)
			}(i)
		}
		close(start)
		wg.Wait()
		for i, res := range results {
			if res.err != nil || (res.status != 200 && res.status != 202) || res.op.TargetID == "" {
				t.Fatalf("round %d goroutine %d failed: %+v", round, i, res)
			}
		}
		if results[0].op.TargetID != results[1].op.TargetID {
			t.Fatalf("round %d mismatched targets: %q vs %q", round, results[0].op.TargetID, results[1].op.TargetID)
		}
		rotWait(t, func() bool {
			s := e.sessions.LookupActive(relayKey)
			return s != nil && s.ID == results[0].op.TargetID && !s.Busy()
		})
	}
}

func TestFleetRotate_LocalBoundedTimeoutAndCanceledReturns503(t *testing.T) {
	e, a, _ := relayEngine(t, "")
	gate := make(chan struct{})
	a.candidateGate, a.gateFirst = gate, true
	s := &APIServer{engines: map[string]*Engine{"rotation": e}}
	c, err := newQueueCenter(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.registerFleetRotate(mux, c, "local", nil)

	// 1) Local POST /v1/fleet/rotate with slow StartSession and short deadline ctx must return 503 promptly.
	req := fleetRequest("local")
	req.Lazy = false
	req.RequestID = "local-slow-timeout"
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	rec := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodPost, "/v1/fleet/rotate", bytes.NewReader(body)).WithContext(shortCtx)
	start := time.Now()
	mux.ServeHTTP(rec, httpReq)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on local deadline exceeded, got %d body=%q", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("local timeout did not return promptly: %v", elapsed)
	}

	// Release gate and wait for background rotation & eager first turn to drain cleanly (zero goroutine leak).
	close(gate)
	rotWait(t, func() bool { return a.at(0) != nil && len(a.at(0).sent()) == 1 })
	a.at(0).events <- Event{Type: EventResult, Done: true, Content: "ok"}
	rotWait(t, func() bool {
		s := e.sessions.LookupActive(relayKey)
		e.rotationMu.Lock()
		workers := len(e.rotationWorkers)
		e.rotationMu.Unlock()
		return s != nil && !s.Busy() && workers == 0
	})

	// 2) Pre-canceled ctx on local POST /v1/fleet/rotate must return 503 (not 500) without rotating.
	beforeID := e.sessions.LookupActive(relayKey).ID
	req2 := fleetRequest("local")
	req2.RequestID = "local-pre-canceled"
	body2, err := json.Marshal(req2)
	if err != nil {
		t.Fatal(err)
	}
	canceledCtx, cancelNow := context.WithCancel(t.Context())
	cancelNow()
	rec2 := httptest.NewRecorder()
	httpReq2 := httptest.NewRequest(http.MethodPost, "/v1/fleet/rotate", bytes.NewReader(body2)).WithContext(canceledCtx)
	mux.ServeHTTP(rec2, httpReq2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on pre-canceled local fleet rotate, got %d body=%q", rec2.Code, rec2.Body.String())
	}
	if afterID := e.sessions.LookupActive(relayKey).ID; afterID != beforeID {
		t.Fatalf("pre-canceled request rotated session from %s to %s", beforeID, afterID)
	}

	// 3) Pre-canceled ctx on /x/sessions/rotate (serveLocalRotation) also returns 503 (not 500).
	rec3 := httptest.NewRecorder()
	httpReq3 := httptest.NewRequest(http.MethodPost, "/x/sessions/rotate", bytes.NewReader(body2)).WithContext(canceledCtx)
	s.handleLocalQueueRotate(rec3, httpReq3)
	if rec3.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on pre-canceled /x/sessions/rotate, got %d body=%q", rec3.Code, rec3.Body.String())
	}
}

func TestQueueWakeSourceRotate_Remote409ErrorBodyPropagatesToFallbackHeader(t *testing.T) {
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/x/sessions/rotate" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"source session or rotation changed"}`))
	}))
	defer remote.Close()
	local, _, _ := relayEngine(t, "")
	center := &APIServer{engines: map[string]*Engine{"rotation": local}}
	addr := relayAddress(t)
	if err := center.StartQueueCenter(QueueCenterConfig{
		Address:  addr,
		Instance: "local",
		Peers:    []QueuePeerConfig{{Name: "remote", URL: remote.URL}},
	}, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(center.Stop)

	e, wake := relayReceipt(t, t.TempDir())
	e.c.rotateTarget = func(ctx context.Context, _ queueSource, id, prompt string) (RotationOperation, int, error) {
		return center.queueCenter.rotateTarget(ctx, queueSource{Instance: "remote", Project: "rotation", SessionKey: relayKey}, id, prompt)
	}
	e.c.step(t.Context())
	if len(e.sent) != 2 {
		t.Fatalf("expected fallback startTurn, got %d turns", len(e.sent))
	}
	firstLine, _, _ := strings.Cut(e.sent[1].Prompt, "\n")
	if !strings.HasPrefix(firstLine, "【远程轮换已降级为当前会话回醒｜原因：") || !strings.Contains(firstLine, "source session or rotation changed") {
		t.Fatalf("fallback header missing remote 409 error text: %q", firstLine)
	}
	if !strings.HasSuffix(e.sent[1].Prompt, wake.Prompt) {
		t.Fatalf("fallback prompt lost original body: %q", e.sent[1].Prompt)
	}
}

func withRotateWake(req *queueEnqueueRequest) { withWake(req); req.WakeSourceRotate = true }

func relayReceipt(t *testing.T, dir string) (*qcEnv, *queueItem) {
	t.Helper()
	e := newQCEnv(t, dir)
	id := e.mustEnqueue("origin", withRotateWake)
	e.c.step(t.Context())
	e.finish(id, queueReportDone, "receipt")
	wakes := e.completions()
	if len(wakes) != 1 || !wakes[0].WakeRotate {
		t.Fatal(wakes)
	}
	return e, wakes[0]
}

func TestQueueWakeSourceRotate_SuccessFallbackCrashHaltAndMultiAttempt(t *testing.T) {
	for _, status := range []int{200, 202, 404, 409, 503, 0, -1} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			e, wake := relayReceipt(t, t.TempDir())
			if status != -1 {
				e.c.rotateTarget = func(ctx context.Context, target queueSource, id, prompt string) (RotationOperation, int, error) {
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) > 15*time.Second || time.Until(deadline) < 14*time.Second || id != "wake-rot-"+wake.ID || prompt != wake.Prompt || target.Instance != qcLocal || target.Project != qcProject || target.SessionKey != qcSrcKey {
						t.Fatal("invalid dispatch", target, id, deadline)
					}
					if !e.c.mu.TryLock() {
						t.Fatal("center locked during rotation")
					}
					e.c.mu.Unlock()
					if status == 0 {
						return RotationOperation{}, 0, context.DeadlineExceeded
					}
					opStatus := "SWITCHED"
					if status == 202 {
						opStatus = "SCHEDULED"
					}
					return RotationOperation{RequestID: id, TargetID: "fresh", Status: opStatus}, status, nil
				}
			}
			e.c.step(t.Context())
			got := e.c.lookup(wake.ID)
			if status == 200 || status == 202 {
				if got.Status != queueStatusDone || got.Result != queueResultDelivered || got.FinishedAt == nil || !strings.Contains(got.Summary, "wake-rot-"+wake.ID) || got.History[len(got.History)-1].Note != "wake rotate delivered" || e.c.inflight[wake.ID] || len(e.sent) != 1 {
					t.Fatal(got)
				}
			} else if len(e.sent) != 2 || !strings.HasPrefix(e.sent[1].Prompt, "【远程轮换已降级为当前会话回醒｜原因：") || !strings.HasSuffix(e.sent[1].Prompt, wake.Prompt) {
				t.Fatal(e.sent)
			}
		})
	}
	t.Run("non-success status on 200 or 202 falls back", func(t *testing.T) {
		for _, tc := range []struct {
			httpStatus int
			opStatus   string
			opErr      string
		}{
			{200, "FAILED", "prepare fresh session: boom"},
			{200, "CANCELLED", "process restarted"},
			{200, "SUPERSEDED", ""},
			{200, "", ""},
			{200, "SCHEDULED", ""},
			{202, "SWITCHED", ""},
			{202, "FAILED", "async fail"},
		} {
			e, wake := relayReceipt(t, t.TempDir())
			e.c.rotateTarget = func(_ context.Context, _ queueSource, id, _ string) (RotationOperation, int, error) {
				return RotationOperation{RequestID: id, TargetID: "fresh", Status: tc.opStatus, Error: tc.opErr}, tc.httpStatus, nil
			}
			e.c.step(t.Context())
			got := e.c.lookup(wake.ID)
			if got.Status == queueStatusDone || got.Result == queueResultDelivered {
				t.Fatalf("case %+v wrongly marked delivered: %+v", tc, got)
			}
			if len(e.sent) != 2 {
				t.Fatalf("case %+v did not fall back to startTurn: %+v", tc, e.sent)
			}
			firstLine, _, _ := strings.Cut(e.sent[1].Prompt, "\n")
			if !strings.HasPrefix(firstLine, "【远程轮换已降级为当前会话回醒｜原因：") ||
				(tc.opStatus != "" && !strings.Contains(firstLine, tc.opStatus)) ||
				(tc.opErr != "" && !strings.Contains(firstLine, tc.opErr)) {
				t.Fatalf("case %+v bad fallback header: %q", tc, firstLine)
			}
		}
	})
	t.Run("replayed running wake rotate halted requeues past dispatch timeout", func(t *testing.T) {
		dir := t.TempDir()
		e, wake := relayReceipt(t, dir)
		e.c.spawn = func(func()) {} // crash after running record, before dispatch completes
		e.c.step(t.Context())
		if e.status(wake.ID) != queueStatusRunning {
			t.Fatal("expected running after crash")
		}
		r := newQCEnv(t, dir)
		r.halted[qcSrcKey] = true
		r.c.step(t.Context())
		got := r.c.lookup(wake.ID)
		if got.Status != queueStatusQueued || got.DispatchedAt != nil || got.Executor == nil || r.c.inflight[wake.ID] || len(r.sent) != 0 {
			t.Fatalf("halted replayed wake rotate must requeue cleanly: %+v", got)
		}
		// Advance past 5m queueDispatchTimeout while still halted: must NOT fail as dispatch_failed.
		r.advance(queueDispatchTimeout + time.Minute)
		r.c.step(t.Context())
		got = r.c.lookup(wake.ID)
		if got.Status != queueStatusQueued || got.Executor == nil || got.LastError != "" {
			t.Fatalf("halted wake rotate failed after dispatch timeout: %+v", got)
		}
		// Unhalt and verify normal delivery succeeds.
		r.halted[qcSrcKey] = false
		r.c.rotateTarget = func(_ context.Context, _ queueSource, id, _ string) (RotationOperation, int, error) {
			return RotationOperation{RequestID: id, TargetID: "fresh", Status: "SWITCHED"}, 200, nil
		}
		r.c.step(t.Context())
		got = r.c.lookup(wake.ID)
		if got.Status != queueStatusDone || got.Result != queueResultDelivered {
			t.Fatalf("unhalted wake rotate failed to deliver: %+v", got)
		}
	})
	t.Run("crash replay and halt", func(t *testing.T) {
		dir := t.TempDir()
		e, wake := relayReceipt(t, dir)
		e.halted[qcSrcKey] = true
		e.c.step(t.Context())
		if e.status(wake.ID) != queueStatusQueued {
			t.Fatal("halt bypass")
		}
		e.halted[qcSrcKey] = false
		e.c.spawn = func(func()) {} // crash after running record, before response
		e.c.step(t.Context())
		if e.status(wake.ID) != queueStatusRunning {
			t.Fatal("missing dispatch")
		}
		// The node committed before the center received the response.
		node, agent, _ := relayEngine(t, "")
		server := &APIServer{engines: map[string]*Engine{"rotation": node}}
		req := queueRotateRequest{Project: "rotation", SessionKey: relayKey, RequestID: "wake-rot-" + wake.ID, Handoff: wake.Prompt}
		first, err := server.rotateLocalSession(t.Context(), req)
		if err != nil || first.Status != "SWITCHED" {
			t.Fatal(first, err)
		}
		r := newQCEnv(t, dir)
		r.halted[qcSrcKey] = true
		r.c.step(t.Context())
		if len(r.sent) != 0 || r.c.inflight[wake.ID] {
			t.Fatal("replay bypassed halt")
		}
		r.halted[qcSrcKey] = false
		r.c.rotateTarget = func(_ context.Context, _ queueSource, id, body string) (RotationOperation, int, error) {
			if id != "wake-rot-"+wake.ID || body != wake.Prompt {
				t.Fatal(id, body)
			}
			req.RequestID, req.Handoff = id, body
			replay, err := server.rotateLocalSession(t.Context(), req)
			if err != nil || replay.TargetID != first.TargetID {
				t.Fatal("replayed a second rotation", replay, err)
			}
			return replay, rotationHTTPStatus(replay), err
		}
		r.c.step(t.Context())
		if r.status(wake.ID) != queueStatusDone || len(r.sent) != 0 {
			t.Fatal("replay failed")
		}
		rotWait(t, func() bool { return node.sessions.LookupActive(relayKey).FirstInput().State == "accepted" })
		agent.at(0).events <- Event{Type: EventResult, Done: true, Content: "done"}
		rotWait(t, func() bool { return !node.sessions.LookupActive(relayKey).Busy() })
	})
	t.Run("late completion", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		id := e.mustEnqueue("late", withRotateWake)
		e.c.step(t.Context())
		attempt := e.c.lookup(id).Attempt
		e.idle(qcProject, qcKey)
		e.advance(1)
		e.c.step(t.Context())
		if _, err := e.c.report(id, "finished", queueTurnReport{Status: queueReportDone, Attempt: attempt, Tail: "late"}); err != nil {
			t.Fatal(err)
		}
		if len(e.completions()) != 2 {
			t.Fatal("missing second wake")
		}
		var ids []string
		e.c.rotateTarget = func(_ context.Context, _ queueSource, id, _ string) (RotationOperation, int, error) {
			ids = append(ids, id)
			return RotationOperation{RequestID: id, Status: "SWITCHED"}, 200, nil
		}
		e.c.step(t.Context())
		e.c.step(t.Context())
		if len(ids) != 2 || ids[0] == ids[1] {
			t.Fatal(ids)
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		e, wake := relayReceipt(t, t.TempDir())
		e.c.rotateTarget = func(_ context.Context, _ queueSource, id, _ string) (RotationOperation, int, error) {
			if _, _, err := e.c.cancel(wake.ID, "cancel"); err != nil {
				t.Fatal(err)
			}
			return RotationOperation{RequestID: id, Status: "SWITCHED"}, 200, nil
		}
		e.c.step(t.Context())
		got := e.c.lookup(wake.ID)
		if got.Status != queueStatusCancelled || got.CancelStopPending || got.StopRecheckAfter != nil || e.c.inflight[wake.ID] {
			t.Fatalf("cancel overwritten, stale stop flags, or inflight leaked: %+v", got)
		}
	})
	t.Run("cancel during rotateTarget failure aborts startTurn and clears stop flags", func(t *testing.T) {
		e, wake := relayReceipt(t, t.TempDir())
		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		e.c.spawn = func(f func()) {
			go func() {
				defer close(done)
				f()
			}()
		}
		e.c.rotateTarget = func(_ context.Context, _ queueSource, _ string, _ string) (RotationOperation, int, error) {
			close(entered)
			<-release
			return RotationOperation{}, http.StatusServiceUnavailable, errors.New("executor unreachable")
		}
		e.c.step(t.Context())
		<-entered
		if _, _, err := e.c.cancel(wake.ID, "cancelled during rotate"); err != nil {
			t.Fatal(err)
		}
		if mid := e.c.lookup(wake.ID); !mid.CancelStopPending {
			t.Fatalf("expected CancelStopPending before rotate returns, got %+v", mid)
		}
		follow := e.mustEnqueue("follow-after-cancel", func(req *queueEnqueueRequest) {
			req.SessionKey = qcSrcKey
		})
		close(release)
		<-done

		e.mu.Lock()
		sentCount := len(e.sent)
		e.mu.Unlock()
		if sentCount != 1 {
			t.Fatalf("cancelled wake rotate must not call startTurn, got %d turns", sentCount)
		}
		got := e.c.lookup(wake.ID)
		e.c.mu.Lock()
		stillInflight := e.c.inflight[wake.ID]
		e.c.mu.Unlock()
		if got.Status != queueStatusCancelled || got.CancelStopPending || got.StopRecheckAfter != nil || stillInflight {
			t.Fatalf("stale cancel state or inflight leaked: %+v inflight=%v", got, stillInflight)
		}
		// Lane must be immediately unblocked for the follow-up order.
		e.c.spawn = func(f func()) { f() }
		e.c.step(t.Context())
		if ids := e.sentIDs(); len(ids) != 2 || ids[1] != follow {
			t.Fatalf("follow-up order on same lane blocked after cancel: sent=%v want %s", ids, follow)
		}
	})
	t.Run("preempt during rotateTarget failure aborts startTurn and clears PreemptStopAttempt", func(t *testing.T) {
		e, wake := relayReceipt(t, t.TempDir())
		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		e.c.spawn = func(f func()) {
			go func() {
				defer close(done)
				f()
			}()
		}
		e.c.rotateTarget = func(_ context.Context, _ queueSource, _ string, _ string) (RotationOperation, int, error) {
			close(entered)
			<-release
			return RotationOperation{}, http.StatusServiceUnavailable, errors.New("executor timeout")
		}
		e.c.step(t.Context())
		<-entered
		highOrder := e.mustEnqueue("high-priority-takeover", func(req *queueEnqueueRequest) {
			req.SessionKey = qcSrcKey
			req.Priority = "P0"
		})
		preemptCompletion(t, e, wake.ID, highOrder)
		if mid := e.c.lookup(wake.ID); mid.Status != queueStatusQueued || mid.PreemptStopAttempt == "" || mid.PreemptedBy != highOrder {
			t.Fatalf("expected queued preempted wake before rotate returns, got %+v", mid)
		}
		close(release)
		<-done

		e.mu.Lock()
		sentCount := len(e.sent)
		e.mu.Unlock()
		if sentCount != 1 {
			t.Fatalf("preempted wake rotate must not call startTurn, got %d turns", sentCount)
		}
		got := e.c.lookup(wake.ID)
		e.c.mu.Lock()
		stillInflight := e.c.inflight[wake.ID]
		e.c.mu.Unlock()
		if got.Status != queueStatusQueued || got.PreemptStopAttempt != "" || got.PreemptedBy != highOrder || stillInflight {
			t.Fatalf("bad post-preempt wake state: %+v inflight=%v", got, stillInflight)
		}
		// High-priority replacement order must dispatch immediately on the same lane.
		e.c.spawn = func(f func()) { f() }
		e.c.step(t.Context())
		if ids := e.sentIDs(); len(ids) != 2 || ids[1] != highOrder {
			t.Fatalf("replacement order did not dispatch immediately: sent=%v want %s", ids, highOrder)
		}
	})
	t.Run("preempt during rotateTarget success and halt mismatch clear stale stop flags", func(t *testing.T) {
		// 1) Preempt during rotateTarget success clears PreemptStopAttempt while preserving PreemptedBy.
		e, wake := relayReceipt(t, t.TempDir())
		var highOrder string
		e.c.rotateTarget = func(_ context.Context, _ queueSource, id, _ string) (RotationOperation, int, error) {
			highOrder = e.mustEnqueue("high-on-success", func(req *queueEnqueueRequest) {
				req.SessionKey = qcSrcKey
				req.Priority = "P0"
			})
			preemptCompletion(t, e, wake.ID, highOrder)
			return RotationOperation{RequestID: id, TargetID: "fresh", Status: "SWITCHED"}, 200, nil
		}
		e.c.step(t.Context())
		got := e.c.lookup(wake.ID)
		if got.Status != queueStatusQueued || got.PreemptStopAttempt != "" || got.PreemptedBy != highOrder || e.c.inflight[wake.ID] {
			t.Fatalf("preempt during rotateTarget success left dirty state: %+v", got)
		}
		// 2) Cancel during dispatch's lock-free c.halt mismatch clears CancelStopPending and StopRecheckAfter.
		e2, wake2 := relayReceipt(t, t.TempDir())
		haltCalls := 0
		e2.c.halt = func(k string) (bool, error) {
			if k == qcSrcKey {
				haltCalls++
				if haltCalls == 2 {
					if _, _, err := e2.c.cancel(wake2.ID, "cancelled during halt check"); err != nil {
						t.Fatal(err)
					}
					return true, nil
				}
			}
			return false, nil
		}
		e2.c.step(t.Context())
		got2 := e2.c.lookup(wake2.ID)
		if haltCalls != 2 || got2.Status != queueStatusCancelled || got2.CancelStopPending || got2.StopRecheckAfter != nil || e2.c.inflight[wake2.ID] {
			t.Fatalf("cancel during halt mismatch left dirty state: calls=%d %+v", haltCalls, got2)
		}
	})
	t.Run("coalescing and restart", func(t *testing.T) {
		e, wake := relayReceipt(t, t.TempDir())
		normal := e.mustEnqueue("normal", func(req *queueEnqueueRequest) { req.SessionKey = qcSrcKey; req.Coalesce = true })
		id := e.mustEnqueue("other", withWake)
		e.halted[qcSrcKey] = true
		e.c.step(t.Context())
		e.finish(id, queueReportDone, "plain")
		e.halted[qcSrcKey] = false
		e.c.mu.Lock()
		for _, it := range e.c.items {
			if it.ID != wake.ID && (it.ID == normal || it.Kind == queueKindCompletion) {
				if e.c.canAutoCoalesceLocked(it, wake) || e.c.canAutoCoalesceLocked(wake, it) {
					t.Error("coalesced", it.ID)
				}
			}
		}
		next := wake.clone()
		next.RestartPending = true
		if err := e.c.commitLocked("restart", next); err != nil {
			t.Fatal(err)
		}
		e.c.mu.Unlock()
		e.c.rotateTarget = func(_ context.Context, _ queueSource, id, prompt string) (RotationOperation, int, error) {
			if prompt != wake.Prompt {
				t.Fatal("modified retry handoff")
			}
			return RotationOperation{}, 409, errors.New("conflict")
		}
		e.c.step(t.Context())
		got := e.sent[len(e.sent)-1]
		if got.ItemID != wake.ID || !strings.HasPrefix(got.Prompt, "【远程轮换已降级为当前会话回醒｜原因：conflict】") || !strings.Contains(got.Prompt, "重启") || got.DispatchPrompt != "" {
			t.Fatal(got)
		}
	})
}

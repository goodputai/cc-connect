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
	"strings"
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
	node.Stop()
	postRotation(t, url+"/v1/fleet/rotate", fleetRequest("remote"), 503)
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
					return RotationOperation{RequestID: id, TargetID: "fresh", Status: "SWITCHED"}, status, nil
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
			return RotationOperation{RequestID: id}, 200, nil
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
			return RotationOperation{RequestID: id}, 200, nil
		}
		e.c.step(t.Context())
		if e.status(wake.ID) != queueStatusCancelled || e.c.inflight[wake.ID] {
			t.Fatal("cancel overwritten or inflight leaked")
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

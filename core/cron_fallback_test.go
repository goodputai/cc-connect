package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

type fbNode struct {
	reachable bool
	unreachAt *time.Time
	rows      map[string]queueSession
}

type fbAlert struct {
	target string
	text   string
}

type fbEnv struct {
	t      *testing.T
	c      *queueCenter
	mu     sync.Mutex
	clock  time.Time
	nodes  map[string]*fbNode
	halted map[string]bool
	sent   []struct {
		instance string
		req      queueTurnRequest
	}
	answer func(instance string, req queueTurnRequest) (int, error)
	alerts []fbAlert
	notes  []string
}

func newFBEnv(t *testing.T) *fbEnv {
	t.Helper()
	c, err := newQueueCenter(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e := &fbEnv{
		t:      t,
		c:      c,
		clock:  time.Date(2026, 12, 12, 8, 20, 0, 0, queueZone),
		nodes:  map[string]*fbNode{},
		halted: map[string]bool{},
		answer: func(string, queueTurnRequest) (int, error) { return http.StatusAccepted, nil },
	}
	e.addSession("ser7", "ser7-claude-ourzhishi", "feishu:oc_bugscan:ou_main")
	e.addSession("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")

	c.now = func() time.Time { e.mu.Lock(); defer e.mu.Unlock(); return e.clock }
	c.spawn = func(f func()) { f() }
	c.halt = func(k string) (bool, error) { e.mu.Lock(); defer e.mu.Unlock(); return e.halted[k], nil }
	c.stallNotifySession = "feishu:oc_ops:ou_master"
	c.notify = func(sessionKey, text string) {
		e.mu.Lock()
		e.notes = append(e.notes, sessionKey+": "+text)
		e.mu.Unlock()
	}
	c.notifyFallback = func(target queueSource, text string) error {
		e.mu.Lock()
		e.alerts = append(e.alerts, fbAlert{target: queueTargetLabel(target), text: text})
		e.mu.Unlock()
		return nil
	}
	c.views = func() map[string]queueView {
		e.mu.Lock()
		defer e.mu.Unlock()
		now := e.clock
		views := make(map[string]queueView, len(e.nodes))
		for inst, node := range e.nodes {
			rows := make([]queueSession, 0, len(node.rows))
			for _, r := range node.rows {
				rows = append(rows, r)
			}
			v := queueView{Known: true, Reachable: node.reachable, Sessions: rows, UnreachableSince: node.unreachAt}
			if node.reachable {
				v.FetchedAt = &now
			}
			views[inst] = v
		}
		return views
	}
	c.startTurn = func(_ context.Context, instance string, req queueTurnRequest) (queueTurnReport, int, error) {
		e.mu.Lock()
		e.sent = append(e.sent, struct {
			instance string
			req      queueTurnRequest
		}{instance: instance, req: req})
		ans := e.answer
		e.mu.Unlock()
		status, err := ans(instance, req)
		if err == nil {
			e.setBusy(instance, req.Project, req.SessionKey, req.ItemID)
		}
		return queueTurnReport{TurnID: "t_" + instance + "_" + req.ItemID, StartedAt: e.clock}, status, err
	}
	return e
}

func (e *fbEnv) addSession(inst, project, sess string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	node := e.nodes[inst]
	if node == nil {
		node = &fbNode{reachable: true, rows: map[string]queueSession{}}
		e.nodes[inst] = node
	}
	node.rows[project+"\x00"+sess] = queueSession{Instance: inst, Project: project, SessionKey: sess, State: "idle"}
}

func (e *fbEnv) setBusy(inst, project, sess, itemID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if node := e.nodes[inst]; node != nil {
		node.rows[project+"\x00"+sess] = queueSession{
			Instance: inst, Project: project, SessionKey: sess,
			State: "busy", ItemID: itemID, TurnID: "t_" + inst + "_" + itemID,
		}
	}
}

func (e *fbEnv) setIdle(inst, project, sess string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if node := e.nodes[inst]; node != nil {
		node.rows[project+"\x00"+sess] = queueSession{Instance: inst, Project: project, SessionKey: sess, State: "idle"}
	}
}

func (e *fbEnv) setReachable(inst string, reachable bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if node := e.nodes[inst]; node != nil {
		node.reachable = reachable
		if !reachable {
			at := e.clock
			node.unreachAt = &at
		} else {
			node.unreachAt = nil
		}
	}
}

func (e *fbEnv) advance(d time.Duration) {
	e.mu.Lock()
	e.clock = e.clock.Add(d)
	e.mu.Unlock()
}

func (e *fbEnv) sentInstances() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.sent))
	for i, s := range e.sent {
		out[i] = s.instance
	}
	return out
}

func (e *fbEnv) finish(itemID, status, reason, tail string) {
	e.t.Helper()
	it := e.c.lookup(itemID)
	if it == nil {
		e.t.Fatalf("item %s not found", itemID)
	}
	e.setIdle(it.Instance, it.Project, it.SessionKey)
	code, err := e.c.report(itemID, "finished", queueTurnReport{
		TurnID: it.TurnID, Attempt: it.Attempt, Status: status, Reason: reason, Tail: tail,
	})
	if err != nil || code != http.StatusOK {
		e.t.Fatalf("report finished(%s) => HTTP %d, %v", status, code, err)
	}
}

func cronFallbackReq(key string) queueEnqueueRequest {
	return queueEnqueueRequest{
		IdempotencyKey: key,
		Executor:       &queueSource{Instance: "ser7", Project: "ser7-claude-ourzhishi", SessionKey: "feishu:oc_bugscan:ou_main"},
		FallbackExecutors: []queueSource{
			{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_bugscan:ou_main"},
		},
		Priority: "P1",
		Prompt:   "Run daily bug scan",
		Title:    "每日Bug扫描",
		Line:     "cron:daily-bug-scan",
		Visible:  &queueVisible{PostToChat: true},
	}
}

func TestCronFallbackPrimaryHealthyNoDoubleRun(t *testing.T) {
	e := newFBEnv(t)
	key := "cron:daily-bug-scan:20261212T0020"

	// Mirror HA crons on primary (ser7) and backup (n239) both fire in the same window.
	res1, code1, err1 := e.c.enqueue(cronFallbackReq(key))
	if err1 != nil || code1 != http.StatusCreated {
		t.Fatalf("first enqueue: HTTP %d err=%v", code1, err1)
	}
	res2, code2, err2 := e.c.enqueue(cronFallbackReq(key))
	if err2 != nil || code2 != http.StatusOK || res2.ID != res1.ID {
		t.Fatalf("mirror duplicate enqueue must reuse single item: HTTP %d id=%s want=%s err=%v", code2, res2.ID, res1.ID, err2)
	}

	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
		t.Fatalf("dispatched instances = %v, want [ser7]", got)
	}
	e.finish(res1.ID, queueReportDone, "", "scan ok: 0 issues")
	e.c.step(context.Background())

	if got := e.sentInstances(); len(got) != 1 {
		t.Fatalf("primary healthy must never double-run backup: dispatched = %v", got)
	}
	it := e.c.lookup(res1.ID)
	if it.Status != queueStatusDone || it.FallbackIndex != 0 || it.FallbackAlert != "" || len(it.FallbackHistory) != 0 {
		t.Fatalf("unexpected fallback state on healthy primary: status=%s idx=%d alert=%q hist=%+v",
			it.Status, it.FallbackIndex, it.FallbackAlert, it.FallbackHistory)
	}
	if len(e.alerts) != 0 || len(e.notes) != 0 {
		t.Fatalf("healthy primary must emit no alerts: alerts=%+v notes=%+v", e.alerts, e.notes)
	}
}

func TestCronFallbackPrimaryOfflineAtEnqueue(t *testing.T) {
	e := newFBEnv(t)
	e.setReachable("ser7", false)

	res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
	if err != nil || code != http.StatusCreated {
		t.Fatalf("enqueue with offline primary: HTTP %d err=%v", code, err)
	}
	if res.FallbackAlert == "" || !strings.Contains(res.FallbackAlert, "定时任务降级") {
		t.Fatalf("expected visible degradation alert in enqueue response, got %+v", res)
	}

	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "n239" {
		t.Fatalf("dispatched = %v, want [n239]", got)
	}
	e.finish(res.ID, queueReportDone, "", "backup scan succeeded")

	it := e.c.lookup(res.ID)
	if it.Status != queueStatusDone || it.Instance != "n239" || it.FallbackIndex != 1 {
		t.Fatalf("item = status:%s instance:%s idx:%d", it.Status, it.Instance, it.FallbackIndex)
	}
	if len(it.FallbackHistory) != 1 || it.FallbackHistory[0].Reason != queueReasonExecutorUnavail {
		t.Fatalf("unexpected fallback history: %+v", it.FallbackHistory)
	}
	if len(e.alerts) != 1 || e.alerts[0].target != "n239/vps-haiku" || len(e.notes) != 1 {
		t.Fatalf("expected visible alert to backup chat and ops session: alerts=%+v notes=%+v", e.alerts, e.notes)
	}
}

func TestCronFallbackPrimaryTriggersAutoFailover(t *testing.T) {
	cases := []struct {
		name       string
		fail       func(e *fbEnv, itemID string)
		wantReason string
	}{
		{
			name: "quota_429_agent_error",
			fail: func(e *fbEnv, id string) {
				e.finish(id, queueReportFailed, "agent_error", "API Error: 429 Individual quota reached")
			},
			wantReason: queueReasonQuotaExceeded,
		},
		{
			name: "standalone_quota_done_text",
			fail: func(e *fbEnv, id string) {
				// Executor runs queueFinishStatus on the full untruncated reply before reporting.
				st, reason := queueFinishStatus(queueReportDone, "", "Individual quota reached")
				e.finish(id, st, reason, "Individual quota reached")
			},
			wantReason: queueReasonQuotaExceeded,
		},
		{
			name: "feishu_230002_bot_not_in_chat",
			fail: func(e *fbEnv, id string) {
				e.finish(id, queueReportFailed, queueReasonBotNotInChat, "feishu send failed: code=230002 msg=Bot/User can NOT be out of the chat")
			},
			wantReason: queueReasonBotNotInChat,
		},
		{
			name: "empty_response",
			fail: func(e *fbEnv, id string) {
				e.finish(id, queueReportDone, "", "")
			},
			wantReason: queueReasonEmptyResponse,
		},
		{
			name: "unreachable_mid_turn",
			fail: func(e *fbEnv, id string) {
				e.setReachable("ser7", false)
				e.advance(queueExecutorGrace + time.Second)
				e.c.step(context.Background())
			},
			wantReason: queueReasonExecutorUnavail,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newFBEnv(t)
			res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
			if err != nil || code != http.StatusCreated {
				t.Fatalf("enqueue: HTTP %d err=%v", code, err)
			}
			// Dispatch on healthy primary first.
			e.c.step(context.Background())
			if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
				t.Fatalf("initial dispatch = %v, want [ser7]", got)
			}
			// Trigger failure on primary.
			tc.fail(e, res.ID)
			// Next step dispatches to backup n239.
			e.c.step(context.Background())
			if got := e.sentInstances(); len(got) != 2 || got[0] != "ser7" || got[1] != "n239" {
				t.Fatalf("dispatch sequence = %v, want [ser7 n239]", got)
			}
			e.finish(res.ID, queueReportDone, "", "backup completed scan")

			it := e.c.lookup(res.ID)
			if it.Status != queueStatusDone || it.Instance != "n239" || it.FallbackIndex != 1 {
				t.Fatalf("unexpected final item: status=%s inst=%s idx=%d", it.Status, it.Instance, it.FallbackIndex)
			}
			if len(it.FallbackHistory) != 1 || it.FallbackHistory[0].Reason != tc.wantReason {
				t.Fatalf("fallback history = %+v, want reason %q", it.FallbackHistory, tc.wantReason)
			}
			if !strings.Contains(it.FallbackAlert, "定时任务降级") || len(e.alerts) != 1 || len(e.notes) != 1 {
				t.Fatalf("expected visible degradation alert: alert=%q alerts=%+v notes=%+v", it.FallbackAlert, e.alerts, e.notes)
			}
		})
	}
}

func TestCronFallbackUnreachableWhileQueued(t *testing.T) {
	e := newFBEnv(t)
	res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
	if err != nil || code != http.StatusCreated {
		t.Fatalf("enqueue: HTTP %d err=%v", code, err)
	}
	// Primary drops offline before dispatch happens.
	e.setReachable("ser7", false)
	e.c.step(context.Background())
	// Next step dispatches on n239.
	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "n239" {
		t.Fatalf("dispatched = %v, want [n239]", got)
	}
	e.finish(res.ID, queueReportDone, "", "ok on backup")
	it := e.c.lookup(res.ID)
	if it.Status != queueStatusDone || it.Instance != "n239" {
		t.Fatalf("unexpected final state: status=%s inst=%s", it.Status, it.Instance)
	}
}

func TestCronFallbackAllExecutorsFailVisibleAlert(t *testing.T) {
	t.Run("runtime_primary_and_backup_both_fail", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())
		e.finish(res.ID, queueReportFailed, "agent_error", "429 Individual quota reached")
		e.c.step(context.Background())
		e.finish(res.ID, queueReportDone, "", "")

		it := e.c.lookup(res.ID)
		if it.Executor != nil || !strings.Contains(it.LastError, "定时任务全链路失败") || !strings.Contains(it.FallbackAlert, "定时任务全链路失败") {
			t.Fatalf("expected visible full-chain failure: exec=%+v err=%q alert=%q", it.Executor, it.LastError, it.FallbackAlert)
		}
		if len(it.FallbackHistory) != 2 ||
			it.FallbackHistory[0].Reason != queueReasonQuotaExceeded ||
			it.FallbackHistory[1].Reason != queueReasonEmptyResponse {
			t.Fatalf("expected 2 fallback history entries (quota -> empty_response), got %+v", it.FallbackHistory)
		}
		// 1 degradation alert + 1 exhausted alert on both ops session and chat target.
		if len(e.notes) != 2 || !strings.Contains(e.notes[1], "定时任务全链路失败") {
			t.Fatalf("expected exhausted alert on ops session, got %+v", e.notes)
		}
		if len(e.alerts) != 2 || !strings.Contains(e.alerts[1].text, "定时任务全链路失败") {
			t.Fatalf("expected exhausted alert on chat target, got %+v", e.alerts)
		}
	})

	t.Run("retry_disabled_all_offline_at_enqueue_reports_error_to_cron", func(t *testing.T) {
		e := newFBEnv(t)
		e.c.cronRetry = cronRetryPolicy{}
		e.setReachable("ser7", false)
		e.setReachable("n239", false)

		engine, _, _ := qxEnv(t)
		engine.cronQueue.Store(&cronQueueDispatch{
			instance: "ser7",
			enqueue: func(_ context.Context, req queueEnqueueRequest) (queueEnqueueResponse, int, error) {
				return e.c.enqueue(req)
			},
		})
		job := &CronJob{
			ID: "scan1", Project: "ser7-claude-ourzhishi", SessionKey: "feishu:oc_bugscan:ou_main",
			Prompt: "scan", QueueDispatch: true,
			FallbackExecutors: []CronTarget{{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_bugscan:ou_main"}},
		}
		handled, err := engine.tryQueueCron(job, e.clock)
		if !handled || err == nil || !strings.Contains(err.Error(), "定时任务全链路失败") {
			t.Fatalf("expected explicit error to record job.LastError, got handled=%v err=%v", handled, err)
		}
		if len(e.notes) != 1 || !strings.Contains(e.notes[0], "定时任务全链路失败") {
			t.Fatalf("expected visible ops alert when all executors offline, got %+v", e.notes)
		}
	})
}

type failing230002Platform struct {
	Platform
	mu  sync.Mutex
	err error
}

func (p *failing230002Platform) setErr(err error) {
	p.mu.Lock()
	p.err = err
	p.mu.Unlock()
}

func (p *failing230002Platform) Send(ctx context.Context, replyCtx any, content string) error {
	p.mu.Lock()
	err := p.err
	p.mu.Unlock()
	if err != nil {
		return err
	}
	return p.Platform.Send(ctx, replyCtx, content)
}

func (p *failing230002Platform) Reply(ctx context.Context, replyCtx any, content string) error {
	p.mu.Lock()
	err := p.err
	p.mu.Unlock()
	if err != nil {
		return err
	}
	return p.Platform.Reply(ctx, replyCtx, content)
}

func TestCronFallbackExecutorBotNotInChat230002(t *testing.T) {
	feishuErr := errors.New("feishu send failed: code=230002 msg=Bot/User can NOT be out of the chat")
	const sessKey = "test:chat:commander"

	setupActive := func(t *testing.T) (*Engine, *failing230002Platform, *tfAgent) {
		t.Helper()
		base := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
		fp := &failing230002Platform{Platform: base}
		agent := &tfAgent{started: make(chan tfStart, 32)}
		engine := NewEngine("test", agent, []Platform{fp}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
		engine.dataDir = t.TempDir()
		t.Cleanup(func() { _ = engine.Stop() })

		engine.ReceiveMessage(fp, &Message{Platform: "test", SessionKey: sessKey, MessageID: "INIT", Content: "INIT", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
		tfNext(t, agent, "INIT").s.finish("INIT-OK")
		qxIdle(t, engine, sessKey)
		return engine, fp, agent
	}

	t.Run("prompt_copy_fast_fail_unlocks_session", func(t *testing.T) {
		engine, fp, agent := setupActive(t)
		fp.setErr(feishuErr)

		api := &APIServer{engines: map[string]*Engine{"test": engine}}
		reports := make(chan queueTurnReport, 4)
		x := newQueueExecutor(api, context.Background(), func(_ context.Context, _, event string, body queueTurnReport) error {
			if event == "finished" {
				reports <- body
			}
			return nil
		})
		x.halt = func(string) (bool, error) { return false, nil }
		_, code, err := x.accept(queueTurnRequest{
			ItemID: "q_230002_vis", Attempt: "a1", Project: "test",
			SessionKey: sessKey, Prompt: "run scan", Visible: true,
		})
		if err != nil || code != http.StatusAccepted {
			t.Fatalf("accept: HTTP %d err=%v", code, err)
		}
		select {
		case rep := <-reports:
			if rep.Status != queueReportFailed || rep.Reason != queueReasonBotNotInChat || !strings.Contains(rep.Tail, "230002") {
				t.Fatalf("unexpected report: %+v", rep)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for fast-fail report")
		}
		select {
		case <-agent.started:
			t.Fatal("agent must not start when visible prompt copy fails with 230002")
		default:
		}
		// Ensure session lock was released cleanly on early return.
		active := engine.sessions.LookupActive(sessKey)
		if !active.TryLock() {
			t.Fatal("active session remained locked after 230002 fast-fail")
		}
		active.Unlock()
	})

	t.Run("final_reply_230002_reports_failed_not_done", func(t *testing.T) {
		engine, fp, agent := setupActive(t)
		fp.setErr(feishuErr)

		api := &APIServer{engines: map[string]*Engine{"test": engine}}
		reports := make(chan queueTurnReport, 4)
		x := newQueueExecutor(api, context.Background(), func(_ context.Context, _, event string, body queueTurnReport) error {
			if event == "finished" {
				reports <- body
			}
			return nil
		})
		x.halt = func(string) (bool, error) { return false, nil }
		_, code, err := x.accept(queueTurnRequest{
			ItemID: "q_230002_reply", Attempt: "a1", Project: "test",
			SessionKey: sessKey, Prompt: "run scan", Visible: false,
		})
		if err != nil || code != http.StatusAccepted {
			t.Fatalf("accept: HTTP %d err=%v", code, err)
		}
		tfNext(t, agent, "run scan").s.finish("scan report body")
		select {
		case rep := <-reports:
			if rep.Status != queueReportFailed || rep.Reason != queueReasonBotNotInChat || !strings.Contains(rep.Tail, "230002") {
				t.Fatalf("final reply 230002 must report failed/bot_not_in_chat, got %+v", rep)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for finished report")
		}
	})
}

func TestCronFallbackNegativeGuardsAndBackwardCompat(t *testing.T) {
	t.Run("halted_group_never_bypasses_via_fallback", func(t *testing.T) {
		e := newFBEnv(t)
		e.setReachable("ser7", false)
		e.halted["feishu:oc_bugscan:ou_main"] = true

		_, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if code != http.StatusLocked || err == nil {
			t.Fatalf("halted group must reject with 423 even when backup is healthy: HTTP %d err=%v", code, err)
		}
	})

	t.Run("mirror_cron_refuses_local_run_when_center_unreachable", func(t *testing.T) {
		engine, _, _ := qxEnv(t)
		engine.cronQueue.Store(&cronQueueDispatch{
			instance: "n239",
			enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
				return queueEnqueueResponse{}, 0, errors.New("dial tcp: connection refused")
			},
		})
		job := &CronJob{
			ID: "mirror1", Project: "vps-haiku", SessionKey: "test:chat:commander",
			Prompt: "scan", QueueDispatch: true,
			PrimaryExecutor:   &CronTarget{Instance: "ser7", Project: "ser7-claude-ourzhishi", SessionKey: "test:chat:commander"},
			FallbackExecutors: []CronTarget{{Instance: "n239", Project: "vps-haiku", SessionKey: "test:chat:commander"}},
			FallbackKey:       "daily-bug-scan",
		}
		handled, err := engine.tryQueueCron(job, time.Now())
		if !handled || err == nil {
			t.Fatalf("mirror fallback job must not fall back to uncoordinated local run: handled=%v err=%v", handled, err)
		}
	})

	t.Run("cron_validation_rejects_invalid_fallback_configs", func(t *testing.T) {
		bad := []*CronJob{
			{
				ID: "no_queue", Project: "p", SessionKey: "feishu:oc_1:ou_1", Prompt: "hi",
				FallbackExecutors: []CronTarget{{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_1:ou_1"}},
			},
			{
				ID: "bad_key", Project: "p", SessionKey: "feishu:oc_1:ou_1", Prompt: "hi", QueueDispatch: true,
				FallbackKey: "bad:key",
			},
			{
				ID: "dup_target", Project: "p", SessionKey: "feishu:oc_1:ou_1", Prompt: "hi", QueueDispatch: true,
				PrimaryExecutor:   &CronTarget{Instance: "ser7", Project: "p", SessionKey: "feishu:oc_1:ou_1"},
				FallbackExecutors: []CronTarget{{Instance: "ser7", Project: "p", SessionKey: "feishu:oc_1:ou_1"}},
			},
			{
				ID: "empty_target_field", Project: "p", SessionKey: "feishu:oc_1:ou_1", Prompt: "hi", QueueDispatch: true,
				FallbackExecutors: []CronTarget{{Instance: "n239", Project: "", SessionKey: "feishu:oc_1:ou_1"}},
			},
		}
		for _, job := range bad {
			if err := validateCronJob(job); err == nil {
				t.Errorf("validateCronJob(%s) expected error, got nil", job.ID)
			}
		}
	})

	t.Run("legacy_jobs_json_backward_compatible", func(t *testing.T) {
		dir := t.TempDir()
		cronsDir := filepath.Join(dir, "crons")
		if err := os.MkdirAll(cronsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		legacyJSON := `[{"id":"legacy01","project":"p","session_key":"feishu:oc_1:ou_1","cron_expr":"20 8 * * *","prompt":"scan","enabled":true,"queue_dispatch":true}]`
		if err := os.WriteFile(filepath.Join(cronsDir, "jobs.json"), []byte(legacyJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		store, err := NewCronStore(dir)
		if err != nil {
			t.Fatalf("NewCronStore legacy load failed: %v", err)
		}
		job := store.Get("legacy01")
		if job == nil || job.PrimaryExecutor != nil || len(job.FallbackExecutors) != 0 || job.FallbackKey != "" {
			t.Fatalf("unexpected legacy job: %+v", job)
		}
		if err := validateCronJob(job); err != nil {
			t.Fatalf("legacy job must validate: %v", err)
		}
		// Update fallback fields via updateFields and reload.
		if err := store.updateFields("legacy01", map[string]any{
			"fallback_executors": []any{map[string]any{
				"instance":    "n239",
				"project":     "vps-haiku",
				"session_key": "feishu:oc_1:ou_1",
			}},
		}); err != nil {
			t.Fatalf("updateFields fallback_executors failed: %v", err)
		}
		reloaded, err := NewCronStore(dir)
		if err != nil {
			t.Fatalf("reload failed: %v", err)
		}
		got := reloaded.Get("legacy01")
		if len(got.FallbackExecutors) != 1 || got.FallbackExecutors[0].Instance != "n239" || got.FallbackExecutors[0].Project != "vps-haiku" {
			t.Fatalf("reloaded fallback_executors = %+v", got.FallbackExecutors)
		}
		_ = fmt.Sprint(got.ID)
	})

	t.Run("fallback_key_only_refuses_local_run_when_center_unreachable", func(t *testing.T) {
		engine, _, _ := qxEnv(t)
		engine.cronQueue.Store(&cronQueueDispatch{
			instance: "n239",
			enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
				return queueEnqueueResponse{}, 0, errors.New("dial tcp: connection refused")
			},
		})
		job := &CronJob{
			ID: "keyonly", Project: "vps-haiku", SessionKey: "test:chat:commander",
			Prompt: "scan", QueueDispatch: true, FallbackKey: "daily-bug-scan",
		}
		handled, err := engine.tryQueueCron(job, time.Now())
		if !handled || err == nil {
			t.Fatalf("fallback_key-only job must not fall back to uncoordinated local run: handled=%v err=%v", handled, err)
		}
	})
}

func TestCronFallbackQuotaHeuristicsNoFalsePositives(t *testing.T) {
	t.Run("long_report_ending_with_429_stays_done_across_executor_and_center", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())

		longReply := strings.Repeat("Normal daily scan finding summary line.\n", 150) +
			"Appendix: yesterday observed 0 occurrences of API Error: 429 Individual quota reached."
		st, reason := queueFinishStatus(queueReportDone, "", longReply)
		if st != queueReportDone {
			t.Fatalf("executor must not flip long normal report to failed: st=%s reason=%s", st, reason)
		}
		tail := finalReplyTail(longReply)
		if len(tail) > 400 {
			t.Fatalf("expected truncated tail <= 400 bytes, got %d", len(tail))
		}
		e.finish(res.ID, st, reason, tail)
		e.c.step(context.Background())

		it := e.c.lookup(res.ID)
		if it.Status != queueStatusDone || it.FallbackIndex != 0 {
			t.Fatalf("center must not re-classify truncated tail as quota failure: status=%s idx=%d err=%q", it.Status, it.FallbackIndex, it.LastError)
		}
		if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
			t.Fatalf("long report must not trigger backup double-run: dispatched=%v", got)
		}
	})

	t.Run("short_normal_reports_mentioning_429_stay_done", func(t *testing.T) {
		normalReplies := []string{
			"今日巡检正常：0 次 HTTP 429，无 quota exceeded 告警。",
			"巡检完成：昨日出现 1 次 HTTP 429 / quota exceeded，当前已恢复。",
			"Daily scan complete: 0 HTTP 429 errors and no quota exceeded events today.",
			`{"status":"ok","rate_limit_exceeded":0}`,
			`{"http_429":0,"note":"no quota exceeded"}`,
			`{"ok":true,"error":null,"summary":"no quota exceeded in last 1h"}`,
			`{"status":"healthy","error":"","note":"rate limit exceeded earlier, recovered"}`,
			`{"status":"ok","code":200,"note":"429 count 0"}`,
			`{"error":null,"note":"quota exceeded yesterday"}`,
			`{"error":"syntax error in SQL"}`,
		}
		for _, reply := range normalReplies {
			st, reason := queueFinishStatus(queueReportDone, "", reply)
			if st != queueReportDone {
				t.Errorf("normal reply %q wrongly flipped to %s (%s)", reply, st, reason)
			}
		}
		if canonical, ok := cronFallbackReason("quota_exceeded: agent_error", ""); !ok || canonical != queueReasonQuotaExceeded {
			t.Fatalf("cronFallbackReason(quota_exceeded: agent_error) = (%q, %v), want (%q, true)", canonical, ok, queueReasonQuotaExceeded)
		}
	})

	t.Run("standalone_provider_quota_envelopes_detected", func(t *testing.T) {
		quotaReplies := []string{
			"Individual quota reached",
			"API Error: 429 Too Many Requests",
			`{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota exceeded"}}`,
			`{"code":429,"message":"request limit"}`,
			`{"error":{"code":429,"message":"slow down"}}`,
			"{\n  \"error\": {\n    \"code\": 429,\n    \"status\": \"RESOURCE_EXHAUSTED\",\n    \"message\": \"Individual quota reached\"\n  }\n}",
			"Error: 429 rate_limit_exceeded",
		}
		for _, reply := range quotaReplies {
			st, reason := queueFinishStatus(queueReportDone, "", reply)
			if st != queueReportFailed || reason != queueReasonQuotaExceeded {
				t.Errorf("standalone quota error %q = (%s, %s), want (failed, quota_exceeded)", reply, st, reason)
			}
		}
		if !isQuotaOrRateLimitText(`{"code":429,"message":"request limit"}`) {
			t.Fatal("isQuotaOrRateLimitText must detect JSON \"code\":429")
		}
		if canonical, ok := cronFallbackReason("agent_error", `{"error":{"code":429,"message":"slow down"}}`); !ok || canonical != queueReasonQuotaExceeded {
			t.Fatalf("cronFallbackReason(JSON 429) = (%q, %v), want (%q, true)", canonical, ok, queueReasonQuotaExceeded)
		}
	})
}

func TestCronFallbackHaltAndFailClosedGuards(t *testing.T) {
	t.Run("primary_halted_and_offline_never_fails_over_to_different_session_key", func(t *testing.T) {
		e := newFBEnv(t)
		e.addSession("n239", "vps-haiku", "feishu:oc_backup_other:ou_main")

		req := queueEnqueueRequest{
			IdempotencyKey: "cron:daily-bug-scan:20261212T0020",
			Executor:       &queueSource{Instance: "ser7", Project: "ser7-claude-ourzhishi", SessionKey: "feishu:oc_bugscan:ou_main"},
			FallbackExecutors: []queueSource{
				{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_backup_other:ou_main"},
			},
			Priority: "P1", Prompt: "scan", Title: "每日Bug扫描", Line: "cron:daily-bug-scan",
		}
		res, code, err := e.c.enqueue(req)
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		// Primary group stops AND primary host goes offline before dispatch.
		e.mu.Lock()
		e.halted["feishu:oc_bugscan:ou_main"] = true
		e.mu.Unlock()
		e.setReachable("ser7", false)

		e.c.step(context.Background())
		if got := e.sentInstances(); len(got) != 0 {
			t.Fatalf("halted primary group must never failover to backup: dispatched=%v", got)
		}
		it := e.c.lookup(res.ID)
		if it.Status != queueStatusQueued || it.Instance != "ser7" {
			t.Fatalf("halted queued item must remain queued on primary (not killed or switched): status=%s inst=%s err=%q",
				it.Status, it.Instance, it.LastError)
		}
	})

	t.Run("halt_check_error_is_fail_closed", func(t *testing.T) {
		e := newFBEnv(t)
		e.c.halt = func(string) (bool, error) { return false, errors.New("halt marker unreadable") }
		_, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if code != http.StatusServiceUnavailable || err == nil {
			t.Fatalf("halt check error must fail-closed with 503, got HTTP %d err=%v", code, err)
		}
	})
}

func TestCronFallbackCrossLaneNoConcurrentDoubleRun(t *testing.T) {
	e := newFBEnv(t)
	// Window T1 starts on ser7, fails with quota, switches to n239 and runs there.
	res1, code1, err1 := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
	if err1 != nil || code1 != http.StatusCreated {
		t.Fatalf("enqueue T1: HTTP %d err=%v", code1, err1)
	}
	e.c.step(context.Background())
	e.finish(res1.ID, queueReportFailed, "agent_error", "API Error: 429 Individual quota reached")
	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 2 || got[1] != "n239" {
		t.Fatalf("expected T1 running on n239, got %v", got)
	}

	// Next window T2 arrives while ser7 is healthy again; T1 is still running on n239!
	e.advance(time.Minute)
	res2, code2, err2 := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0021"))
	if err2 != nil || code2 != http.StatusCreated {
		t.Fatalf("enqueue T2: HTTP %d err=%v", code2, err2)
	}
	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 2 {
		t.Fatalf("T2 on primary must NOT dispatch while T1 is running on backup: dispatched=%v", got)
	}
	if it2 := e.c.lookup(res2.ID); it2.Status != queueStatusQueued {
		t.Fatalf("T2 status = %s, want queued", it2.Status)
	}

	// Once T1 finishes on n239, T2 dispatches cleanly on ser7.
	e.finish(res1.ID, queueReportDone, "", "T1 done on backup")
	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 3 || got[2] != "ser7" {
		t.Fatalf("after T1 completes, T2 should dispatch on ser7: dispatched=%v", got)
	}
}

func TestCronFallbackProbeStaleFleetSnapshotNoFalseFailover(t *testing.T) {
	e := newFBEnv(t)
	// Simulate stale fleet snapshot: ser7 is reachable, but its newly created session is not in cached views yet.
	e.mu.Lock()
	delete(e.nodes["ser7"].rows, "ser7-claude-ourzhishi\x00feishu:oc_bugscan:ou_main")
	e.mu.Unlock()
	e.c.probeInboundTarget = func(src *queueSource) (bool, error) {
		return src.Instance == "ser7", nil
	}

	res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
	if err != nil || code != http.StatusCreated {
		t.Fatalf("enqueue with probe hit: HTTP %d err=%v", code, err)
	}
	// Immediate step() still sees stale fleet snapshot (session absent from views),
	// yet must dispatch directly to primary ser7 instead of falsely failing session_not_found.
	e.c.step(context.Background())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
		t.Fatalf("stale fleet snapshot must not falsely fail over: dispatched=%v", got)
	}
	e.finish(res.ID, queueReportDone, "", "primary ok after restart")
	if it := e.c.lookup(res.ID); it.Status != queueStatusDone || it.FallbackIndex != 0 {
		t.Fatalf("unexpected item state: status=%s idx=%d", it.Status, it.FallbackIndex)
	}
}

func TestCronFallbackPersistenceAcrossCenterRestart(t *testing.T) {
	dir := t.TempDir()
	c1, err := newQueueCenter(dir)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 12, 12, 8, 20, 0, 0, queueZone)
	c1.now = func() time.Time { return clock }
	c1.spawn = func(f func()) { f() }
	c1.halt = func(string) (bool, error) { return false, nil }
	c1.views = func() map[string]queueView {
		now := clock
		return map[string]queueView{
			"ser7": {Known: true, Reachable: false, UnreachableSince: &now},
			"n239": {Known: true, Reachable: true, FetchedAt: &now, Sessions: []queueSession{
				{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_bugscan:ou_main", State: "idle"},
			}},
		}
	}
	res, code, err := c1.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
	if err != nil || code != http.StatusCreated {
		t.Fatalf("enqueue: HTTP %d err=%v", code, err)
	}

	// Reload a fresh center from the same persisted directory.
	c2, err := newQueueCenter(dir)
	if err != nil {
		t.Fatal(err)
	}
	it := c2.lookup(res.ID)
	if it == nil {
		t.Fatal("reloaded item missing")
	}
	if it.PrimaryExecutor == nil || it.PrimaryExecutor.Instance != "ser7" ||
		len(it.FallbackExecutors) != 1 || it.FallbackIndex != 1 ||
		len(it.FallbackHistory) != 1 || !strings.Contains(it.FallbackAlert, "定时任务降级") {
		t.Fatalf("fallback metadata lost across restart: %+v", it)
	}
}

func TestCronFallbackDispatchStatusCodes(t *testing.T) {
	cases := []struct {
		name         string
		status       int
		errMsg       string
		wantFailover bool
	}{
		{"404_session_missing_fails_over", http.StatusNotFound, "session not found", true},
		{"400_bad_request_fails_over", http.StatusBadRequest, "bad session target", true},
		{"503_generic_fails_over", http.StatusServiceUnavailable, "executor overloaded", true},
		{"409_busy_requeues_no_failover", http.StatusConflict, "session busy", false},
		{"423_halted_requeues_no_failover", http.StatusLocked, "group is stopped", false},
		{"503_stop_marker_fail_closed_no_failover", http.StatusServiceUnavailable, "cannot check group stop marker", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newFBEnv(t)
			e.answer = func(instance string, _ queueTurnRequest) (int, error) {
				if instance == "ser7" {
					return tc.status, errors.New(tc.errMsg)
				}
				return http.StatusAccepted, nil
			}
			res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
			if err != nil || code != http.StatusCreated {
				t.Fatalf("enqueue: HTTP %d err=%v", code, err)
			}
			e.c.step(context.Background())
			it := e.c.lookup(res.ID)
			if tc.wantFailover {
				if it.Instance != "n239" || it.FallbackIndex != 1 {
					t.Fatalf("expected failover to n239, got inst=%s idx=%d", it.Instance, it.FallbackIndex)
				}
			} else {
				if it.Instance != "ser7" || it.FallbackIndex != 0 {
					t.Fatalf("expected NO failover, got inst=%s idx=%d", it.Instance, it.FallbackIndex)
				}
				if it.Status != queueStatusQueued || it.DispatchedAt != nil {
					t.Fatalf("expected clean requeue without aging to dispatch_failed: status=%s dispatchedAt=%v", it.Status, it.DispatchedAt)
				}
				// Advance past queueDispatchTimeout and verify repeated ticks still never bypass fail-closed guard.
				e.advance(queueDispatchTimeout + time.Minute)
				e.c.step(context.Background())
				it = e.c.lookup(res.ID)
				if it.Instance != "ser7" || it.FallbackIndex != 0 || it.Status != queueStatusQueued {
					t.Fatalf("after dispatchTimeout must still stay on ser7 without failover: inst=%s idx=%d status=%s", it.Instance, it.FallbackIndex, it.Status)
				}
			}
		})
	}
}

func TestCronFallbackSessionNoticeHTTPEndpoint(t *testing.T) {
	engine, p, agent := qxEnv(t)
	const sessKey = "test:chat:commander"
	engine.ReceiveMessage(p, &Message{Platform: "test", SessionKey: sessKey, MessageID: "INIT", Content: "INIT", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, agent, "INIT").s.finish("INIT-OK")
	qxIdle(t, engine, sessKey)

	api := &APIServer{engines: map[string]*Engine{"test": engine}}
	post := func(body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/x/sessions/notice", bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		api.handleSessionNotice(rec, req)
		return rec
	}

	if rec := post(queueNoticeRequest{Project: "", SessionKey: sessKey, Text: "hi"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing project = HTTP %d, want 400", rec.Code)
	}
	if rec := post(queueNoticeRequest{Project: "unknown", SessionKey: sessKey, Text: "hi"}); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unknown project = HTTP %d, want 503", rec.Code)
	}
	if rec := post(queueNoticeRequest{Project: "test", SessionKey: "otherplatform:chat:missing", Text: "hi"}); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unroutable session = HTTP %d, want 503", rec.Code)
	}
	if rec := post(queueNoticeRequest{Project: "test", SessionKey: sessKey, Text: "【定时任务降级】测试通知"}); rec.Code != http.StatusNoContent {
		t.Fatalf("valid notice = HTTP %d (%s), want 204", rec.Code, rec.Body.String())
	}

	// End-to-end HTTP forwarding via queueRemote.postSessionNotice -> /x/sessions/notice.
	mux := http.NewServeMux()
	mux.HandleFunc("POST /x/sessions/notice", api.handleSessionNotice)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	remote := &queueRemote{
		name:   "n239",
		url:    srv.URL,
		client: srv.Client(),
	}
	if err := remote.postSessionNotice(context.Background(), queueSource{Instance: "n239", Project: "test", SessionKey: sessKey}, "【定时任务降级】远端转发测试"); err != nil {
		t.Fatalf("remote.postSessionNotice failed: %v", err)
	}
	sent := strings.Join(p.getSent(), "\n")
	if !strings.Contains(sent, "【定时任务降级】测试通知") || !strings.Contains(sent, "【定时任务降级】远端转发测试") {
		t.Fatalf("expected both notice messages delivered to platform, got %q", sent)
	}
}

func TestCronFallbackUTF8TruncationAndSchedulerUpdateJob(t *testing.T) {
	// Verify multi-byte UTF-8 Chinese strings are never corrupted by truncation.
	zh := strings.Repeat("飞书发送失败配额已耗尽", 30)
	got := truncateQueueTail(zh, 25)
	if !utf8.ValidString(got) || !strings.HasSuffix(got, "...") {
		t.Fatalf("truncated UTF-8 invalid: %q", got)
	}
	if len([]rune(got)) != 28 {
		t.Fatalf("expected 25 runes + '...' = 28 runes, got %d", len([]rune(got)))
	}

	// Verify CronScheduler.UpdateJob preserves detailed validation errors and supports clearing.
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sched := NewCronScheduler(store)
	sched.SetPolicy(CronPolicy{Enforce: false}) // existing job fixture
	job := &CronJob{
		ID: "j1", Project: "p", SessionKey: "feishu:oc_1:ou_1",
		CronExpr: "20 8 * * *", Prompt: "scan", Enabled: false, QueueDispatch: true,
	}
	if err := store.Add(job); err != nil {
		t.Fatal(err)
	}
	if err := sched.UpdateJob("j1", "fallback_key", "bad:key"); err == nil || !strings.Contains(err.Error(), "must not contain") {
		t.Fatalf("expected detailed validation error from UpdateJob, got %v", err)
	}
	if err := sched.UpdateJob("j1", "fallback_executors", "n239/vps-haiku/feishu:oc_1:ou_1"); err != nil {
		t.Fatalf("set fallback_executors failed: %v", err)
	}
	if err := sched.UpdateJob("j1", "fallback_executors", ""); err != nil {
		t.Fatalf("clear fallback_executors failed: %v", err)
	}
	if cleared := store.Get("j1"); len(cleared.FallbackExecutors) != 0 {
		t.Fatalf("expected empty fallback_executors after clear, got %+v", cleared.FallbackExecutors)
	}
}

func TestCronFallbackColdStartFleetWarmingNoFalseFailover(t *testing.T) {
	t.Run("uninitialized_fleet_blocks_false_enqueue_and_step_failover", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}

		// Simulate cold-start views: Known=true, Reachable=false, FetchedAt=nil, UnreachableSince=nil.
		coldViews := func() map[string]queueView {
			return map[string]queueView{
				"ser7": {Known: true, Reachable: false, Sessions: []queueSession{}},
				"n239": {Known: true, Reachable: false, Sessions: []queueSession{}},
			}
		}
		origViews := e.c.views
		e.c.views = coldViews

		if _, code2, err2 := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0021")); code2 != http.StatusServiceUnavailable || err2 == nil {
			t.Fatalf("cold-start enqueue = HTTP %d err=%v, want 503", code2, err2)
		}
		e.c.step(context.Background())
		it := e.c.lookup(res.ID)
		if it.Status != queueStatusQueued || it.Instance != "ser7" || it.FallbackIndex != 0 {
			t.Fatalf("cold-start step must not false-failover or kill: status=%s inst=%s idx=%d", it.Status, it.Instance, it.FallbackIndex)
		}
		if len(e.alerts) != 0 {
			t.Fatalf("cold-start must emit zero alerts, got %+v", e.alerts)
		}

		e.c.views = origViews
		e.c.step(context.Background())
		if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
			t.Fatalf("expected normal dispatch on ser7 after warmup, got %v", got)
		}
	})

	t.Run("primary_real_failure_switches_to_warming_backup_and_waits_for_poll", func(t *testing.T) {
		e := newFBEnv(t)
		res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue: HTTP %d err=%v", code, err)
		}
		e.c.step(context.Background())

		origViews := e.c.views
		e.c.views = func() map[string]queueView {
			v := origViews()
			v["n239"] = queueView{Known: true, Reachable: false, Sessions: []queueSession{}}
			return v
		}
		e.finish(res.ID, queueReportFailed, "agent_error", "Individual quota reached")
		it := e.c.lookup(res.ID)
		if it.Status != queueStatusQueued || it.Instance != "n239" || it.FallbackIndex != 1 {
			t.Fatalf("expected switch to warming n239 in queued state, got status=%s inst=%s idx=%d", it.Status, it.Instance, it.FallbackIndex)
		}
		e.c.step(context.Background())
		if it := e.c.lookup(res.ID); it.Status != queueStatusQueued || it.Instance != "n239" {
			t.Fatalf("expected n239 to wait while warming, got status=%s inst=%s", it.Status, it.Instance)
		}
		e.c.views = origViews
		e.c.step(context.Background())
		if got := e.sentInstances(); len(got) != 2 || got[1] != "n239" {
			t.Fatalf("expected dispatch to n239 after warmup, got %v", got)
		}
	})
}

func TestCronFallbackManagementAPIAtomicPatchAndDuplicateResponse(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sched := NewCronScheduler(store)
	sched.SetPolicy(CronPolicy{Enforce: false}) // existing job fixture
	job := &CronJob{
		ID: "mgmt1", Project: "ser7-claude-ourzhishi", SessionKey: "feishu:oc_bugscan:ou_main",
		CronExpr: "20 8 * * *", Prompt: "scan", Enabled: false, QueueDispatch: false,
	}
	if err := store.Add(job); err != nil {
		t.Fatal(err)
	}
	mgmt := &ManagementServer{cronScheduler: sched}

	patch := func(body map[string]any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPatch, "/api/v1/cron/mgmt1", bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		mgmt.handleCronByID(rec, req)
		return rec
	}

	rec := patch(map[string]any{
		"queue_dispatch":     true,
		"primary_executor":   "ser7/ser7-claude-ourzhishi/feishu:oc_bugscan:ou_main",
		"fallback_executors": "n239/vps-haiku/feishu:oc_bugscan:ou_main",
		"fallback_key":       "daily-bug-scan",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("atomic enable+fallback PATCH = HTTP %d (%s), want 200", rec.Code, rec.Body.String())
	}
	got := store.Get("mgmt1")
	if !got.QueueDispatch || got.PrimaryExecutor == nil || len(got.FallbackExecutors) != 1 || got.FallbackKey != "daily-bug-scan" {
		t.Fatalf("unexpected job after atomic PATCH: %+v", got)
	}

	if rec := patch(map[string]any{"queue_dispatch": false}); rec.Code != http.StatusBadRequest {
		t.Fatalf("disable queue_dispatch with fallback set = HTTP %d, want 400", rec.Code)
	}

	rec = patch(map[string]any{
		"queue_dispatch":     false,
		"primary_executor":   "",
		"fallback_executors": "",
		"fallback_key":       "",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("atomic clear+disable PATCH = HTTP %d (%s), want 200", rec.Code, rec.Body.String())
	}
	got = store.Get("mgmt1")
	if got.QueueDispatch || got.PrimaryExecutor != nil || len(got.FallbackExecutors) != 0 || got.FallbackKey != "" {
		t.Fatalf("expected cleared fallback fields after atomic PATCH: %+v", got)
	}

	// Verify enqueueResponseLocked does not leak LastError on RestartPending active items.
	e := newFBEnv(t)
	res, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261212T0020"))
	if err != nil || code != http.StatusCreated {
		t.Fatalf("enqueue: HTTP %d err=%v", code, err)
	}
	e.c.mu.Lock()
	it := e.c.items[res.ID].clone()
	it.RestartPending = true
	it.LastError = "lost-finish: executor restarted"
	e.c.items[res.ID] = it
	dup := e.c.enqueueResponseLocked(it, e.c.views())
	e.c.mu.Unlock()
	if dup.Error != "" {
		t.Fatalf("active RestartPending item must not expose Error in enqueue response, got %q", dup.Error)
	}
}

func TestCronFallbackStoreDeepCopyAndValidationNoDataRace(t *testing.T) {
	store, err := NewCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	job := &CronJob{
		ID: "race1", Project: "ser7-claude-ourzhishi", SessionKey: "feishu:oc_bugscan:ou_main",
		CronExpr: "20 8 * * *", Prompt: "scan", Enabled: true, QueueDispatch: true,
		PrimaryExecutor:   &CronTarget{Instance: "ser7", Project: "ser7-claude-ourzhishi", SessionKey: "feishu:oc_bugscan:ou_main"},
		FallbackExecutors: []CronTarget{{Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_bugscan:ou_main"}},
		FallbackKey:       "daily-bug-scan",
	}
	if err := store.Add(job); err != nil {
		t.Fatal(err)
	}

	// Verify failed updateFields check never mutates stored job slice.
	checkErr := store.updateFields("race1", map[string]any{"description": "tmp"}, func(*CronJob) error {
		return errors.New("rejected check")
	})
	if checkErr == nil {
		t.Fatal("expected check error")
	}
	if got := store.Get("race1"); got.Description != "" || len(got.FallbackExecutors) != 1 || got.FallbackExecutors[0].Instance != "n239" {
		t.Fatalf("rollback corrupted stored job: %+v", got)
	}

	// Run concurrent Get/List/MarkRun/updateFields/validateCronQueue under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				got := store.Get("race1")
				if got != nil {
					_ = validateCronQueue(got)
					_ = got.FallbackExecutors[0].Instance
				}
				for _, item := range store.List() {
					_ = item.FallbackExecutors[0].Instance
				}
				if id%2 == 0 {
					store.MarkRun("race1", nil)
				} else {
					_ = store.updateFields("race1", map[string]any{"description": fmt.Sprintf("run-%d-%d", id, i)})
				}
			}
		}(g)
	}
	wg.Wait()
}

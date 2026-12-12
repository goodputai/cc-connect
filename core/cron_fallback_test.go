package core

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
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
				e.finish(id, queueReportDone, "", "Individual quota reached")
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

	t.Run("all_offline_at_enqueue_reports_error_to_cron", func(t *testing.T) {
		e := newFBEnv(t)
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
}

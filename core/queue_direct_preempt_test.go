package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const directPreemptTestKey = "test:chat:commander"

func directPreemptTestCenter(t *testing.T, e *Engine) (*queueCenter, *queueRemote, *atomic.Int32) {
	t.Helper()
	c, err := newQueueCenter(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.halt = func(string) (bool, error) { return false, nil }
	api := &APIServer{engines: map[string]*Engine{"test": e}}
	x := newQueueExecutor(api, ctx, func(_ context.Context, item, event string, body queueTurnReport) error {
		_, err := c.report(item, event, body)
		return err
	})
	api.queueTurns = x
	x.halt = c.halt
	c.views = func() map[string]queueView {
		now := time.Now()
		return map[string]queueView{"exec": {Known: true, Reachable: true, FetchedAt: &now, Sessions: api.queueSessions("exec")}}
	}
	c.startTurn = func(_ context.Context, _ string, req queueTurnRequest) (queueTurnReport, int, error) {
		return x.accept(req)
	}
	var stops atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/x/sessions/stop" {
			http.NotFound(w, r)
			return
		}
		x.serveSessionStop(w, r)
	}))
	t.Cleanup(server.Close)
	remote := &queueRemote{url: server.URL, client: server.Client()}
	c.stopSession = func(ctx context.Context, _ string, req queueSessionStopRequest) error {
		stops.Add(1)
		return remote.stopSession(ctx, req)
	}
	return c, remote, &stops
}

func postDirectPreemptTestOrder(t *testing.T, c *queueCenter) string {
	t.Helper()
	mux := http.NewServeMux()
	c.register(mux)
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/v1/queue/items", strings.NewReader(
		`{"idempotency_key":"new","instance":"exec","project":"test","session_key":"test:chat:commander","prompt":"NEW ORDER","preempt":true}`)))
	if res.Code != http.StatusCreated {
		t.Fatalf("enqueue: HTTP %d %s", res.Code, res.Body)
	}
	var result queueEnqueueResponse
	if err := json.Unmarshal(res.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result.ID
}

func TestQueueDirectPreemptActiveTimer(t *testing.T) {
	e, p, a := qxEnv(t)
	c, _, stops := directPreemptTestCenter(t, e)
	c.tick = time.Hour // the new order must start on the stop kick
	// Seed a reuse-session just as a real timer configured from chat would.
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: directPreemptTestKey, MessageID: "seed",
		UserID: "ou_commander", Content: "SEED", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, a, "SEED").s.finish("SEED-DONE")
	qxIdle(t, e, directPreemptTestKey)

	store, err := NewTimerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	scheduler := NewTimerScheduler(store)
	scheduler.RegisterEngine("test", e)
	timer := &TimerJob{ID: "timer", Project: "test", SessionKey: directPreemptTestKey,
		ScheduledAt: time.Now(), Prompt: "TIMER HOLD", Mute: true}
	if err := store.Add(timer); err != nil {
		t.Fatal(err)
	}
	go scheduler.executeJob(timer.ID)
	old := tfNext(t, a, timer.Prompt).s
	row := e.queueSessionSnapshot()[directPreemptTestKey]
	if row.TurnSource != "timer" || row.LastEventAt == nil {
		t.Fatalf("unexpected timer view: %+v", row)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				old.mu.Lock()
				if old.closed {
					old.mu.Unlock()
					return
				}
				select {
				case old.events <- Event{Type: EventText, Content: "timer activity"}:
				default:
				}
				old.mu.Unlock()
			}
		}
	}()
	tfWait(t, func() bool {
		got := e.queueSessionSnapshot()[directPreemptTestKey]
		return got.LastEventAt != nil && got.LastEventAt.After(*row.LastEventAt)
	})

	id := postDirectPreemptTestOrder(t, c)
	// WAL replay must preserve the request until it can be acted on.
	reopened, err := newQueueCenter(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.lookup(id); !got.Preempt || got.Priority != "P1" {
		t.Fatalf("pending request after replay: %+v", got)
	}
	runDone := make(chan struct{})
	go func() { defer close(runDone); c.run(ctx) }()
	defer func() { cancel(); <-runDone }()

	var next tfStart
	select {
	case next = <-a.started:
		if !strings.Contains(next.prompt, "NEW ORDER") {
			t.Fatalf("unexpected next turn: %s", next.prompt)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("new order did not start: timer alive=%v, order=%s, stop calls=%d",
			old.Alive(), c.lookup(id).Status, stops.Load())
	}
	if old.Alive() || next.s == old || stops.Load() != 1 {
		t.Fatalf("timer not closed before next order: alive=%v stop calls=%d", old.Alive(), stops.Load())
	}
	tfWait(t, func() bool { return store.Get(timer.ID).Fired })
	if got := store.Get(timer.ID); got.LastError != errDirectTurnPreempted.Error() {
		t.Fatalf("timer terminal outcome: %+v", got)
	}
	if got := c.lookup(id); got.Preempt || got.PreemptTurnStartedAt != nil || got.PreemptAttempts != 0 {
		t.Fatalf("preempt marker survived dispatch: %+v", got)
	}
	c.mu.Lock()
	count := len(c.items)
	c.mu.Unlock()
	if count != 1 {
		t.Fatalf("preempt created unexpected queue entries or wakes: %d", count)
	}
	next.s.finish("NEW-DONE")
	tfWait(t, func() bool { return c.lookup(id).Status == queueStatusDone })
	qxIdle(t, e, directPreemptTestKey)
}

func TestQueueDirectPreemptActiveHeartbeat(t *testing.T) {
	e, _, a := qxEnv(t)
	c, remote, stops := directPreemptTestCenter(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.spawn = func(f func()) { f() }
	ended := make(chan error, 1)
	go func() { ended <- e.ExecuteHeartbeat(directPreemptTestKey, "HEARTBEAT HOLD", true) }()
	old := tfNext(t, a, "HEARTBEAT HOLD").s
	row := e.queueSessionSnapshot()[directPreemptTestKey]
	stale := queueSessionStopRequest{Project: "test", SessionKey: directPreemptTestKey,
		TurnStartedAt: row.TurnStartedAt.Add(-time.Nanosecond), Preempt: true}
	if err := remote.stopSession(ctx, stale); !errors.Is(err, errQueueTurnChanged) {
		t.Fatalf("executor accepted stale direct-turn identity: %v", err)
	}
	legacy := queueSessionStopRequest{Project: "test", SessionKey: directPreemptTestKey,
		TurnStartedAt: *row.TurnStartedAt}
	if err := remote.stopSession(ctx, legacy); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Fatalf("legacy request without activity timestamp did not fail closed: %v", err)
	}
	id := postDirectPreemptTestOrder(t, c)
	c.step(ctx)
	if stops.Load() != 1 || old.Alive() {
		t.Fatalf("heartbeat was not stopped: alive=%v stop calls=%d", old.Alive(), stops.Load())
	}
	if err := <-ended; !errors.Is(err, errDirectTurnPreempted) {
		t.Fatalf("heartbeat outcome: %v", err)
	}
	c.step(ctx)
	tfNext(t, a, "NEW ORDER").s.finish("NEW-DONE")
	tfWait(t, func() bool { return c.lookup(id).Status == queueStatusDone })
	qxIdle(t, e, directPreemptTestKey)
}

func TestQueueDirectPreemptProtectsHuman(t *testing.T) {
	for _, sender := range []string{"ou_commander", "web-admin"} {
		t.Run(sender, func(t *testing.T) {
			e, p, a := qxEnv(t)
			c, remote, stops := directPreemptTestCenter(t, e)
			c.spawn = func(f func()) { f() }
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			go e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: directPreemptTestKey,
				MessageID: "human", UserID: sender, Content: "HUMAN HOLD", ReplyCtx: tfContext{"chat", "", "root"}})
			old := tfNext(t, a, "HUMAN HOLD").s
			row := e.queueSessionSnapshot()[directPreemptTestKey]
			if row.TurnSource != "human" {
				t.Fatalf("manual turn source: %q", row.TurnSource)
			}
			id := postDirectPreemptTestOrder(t, c)
			c.step(ctx)
			if stops.Load() != 0 || c.lookup(id).Status != queueStatusQueued {
				t.Fatalf("center attempted to stop human or dispatched too soon: attempts=%d", stops.Load())
			}
			if err := remote.stopSession(ctx, queueSessionStopRequest{
				Project: "test", SessionKey: directPreemptTestKey,
				TurnStartedAt: *row.TurnStartedAt, Preempt: true,
			}); !errors.Is(err, errQueueTurnChanged) {
				t.Fatalf("executor did not reject a matching human stop: %v", err)
			}
			if !old.Alive() {
				t.Fatal("human backend was closed")
			}
			old.finish("HUMAN-DONE")
			qxIdle(t, e, directPreemptTestKey)
			if !tfSaw(p.tfPlatform, "HUMAN-DONE") {
				t.Fatal("human turn did not complete")
			}
			c.step(ctx)
			tfNext(t, a, "NEW ORDER").s.finish("NEW-DONE")
			tfWait(t, func() bool { return c.lookup(id).Status == queueStatusDone })
			qxIdle(t, e, directPreemptTestKey)
		})
	}
}

func TestQueueDirectPreemptRetryAndSuccessor(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	ctx := context.Background()
	setRow := func(at time.Time, source string) {
		env.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey,
			State: "busy", TurnSource: source, TurnStartedAt: &at, LastEventAt: &at}
	}
	old := env.clock
	setRow(old, "cron")
	var requests []queueSessionStopRequest
	env.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
		requests = append(requests, req)
		return errors.New("lost stop response")
	}
	id := env.mustEnqueue("preempt", func(req *queueEnqueueRequest) { req.Preempt = true })
	for attempt := 1; attempt <= queueDirectPreemptMaxAttempts+1; attempt++ {
		for range 10 {
			env.c.step(ctx)
		}
		if want := min(attempt, queueDirectPreemptMaxAttempts); len(requests) != want {
			t.Fatalf("unthrottled or missing attempt: got %d, want %d", len(requests), want)
		}
		env.advance(env.c.tick)
	}
	for _, req := range requests {
		if !req.Preempt || !req.TurnStartedAt.Equal(old) || !req.LastEventAt.IsZero() {
			t.Fatalf("unfenced request: %+v", req)
		}
	}
	reopened, err := newQueueCenter(env.c.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.lookup(id); got.PreemptTurnStartedAt == nil || !got.PreemptTurnStartedAt.Equal(old) ||
		got.PreemptAttempts != queueDirectPreemptMaxAttempts {
		t.Fatalf("turn fence or budget lost during WAL replay: %+v", got)
	}
	reopened.views, reopened.now, reopened.spawn = env.c.views, env.c.now, env.c.spawn
	reopened.halt, reopened.stopSession = env.c.halt, env.c.stopSession
	reopened.step(ctx)
	if len(requests) != queueDirectPreemptMaxAttempts {
		t.Fatalf("restart reset the stop budget: %v", requests)
	}
	setRow(env.clock, "timer")
	env.c.step(ctx)
	if len(requests) != queueDirectPreemptMaxAttempts || env.status(id) != queueStatusQueued {
		t.Fatalf("old request retargeted a successor: requests=%v", requests)
	}
	// A request is fenced even if the turn changes before the first
	// scheduling pass observes it.
	second := env.mustEnqueue("second", func(req *queueEnqueueRequest) { req.Preempt = true })
	env.advance(env.c.tick)
	setRow(env.clock, "timer")
	env.c.step(ctx)
	if len(requests) != queueDirectPreemptMaxAttempts || env.status(second) != queueStatusQueued {
		t.Fatalf("enqueue-time fence did not protect the successor: requests=%v", requests)
	}
	env.idle(qcProject, qcKey)
	env.c.step(ctx)
	if env.status(id) != queueStatusRunning {
		t.Fatal("idle lane still blocked after stop attempts were exhausted")
	}
}

func TestQueueDirectPreemptSourceAllowlist(t *testing.T) {
	for _, source := range []string{"timer", "cron", "heartbeat", "webhook", "batch-inbox", "human", "web-admin", "ou_user", "", "unknown"} {
		var session Session
		session.setQueueTurn(time.Now(), source, "", 0)
		want := source
		switch source {
		case "human", "web-admin", "ou_user", "", "unknown":
			want = "human"
		}
		if got := session.queueTurnSource; got != want {
			t.Errorf("sender %q: source=%q want %q", source, got, want)
		}
		if want == "human" && isPreemptibleDirectTurnSource(source) {
			t.Errorf("source %q may not be preempted", source)
		}
	}
}

func TestQueueDirectPreemptProtectsInjectedHuman(t *testing.T) {
	e, p, _ := qxEnv(t)
	_, remote, _ := directPreemptTestCenter(t, e)
	session := e.sessions.GetOrCreateActive(directPreemptTestKey)
	if !session.TryLock() {
		t.Fatal("session is already busy")
	}
	defer session.Unlock()
	started := time.Now()
	session.setQueueTurn(started, "timer", "", queueDefaultStallAfter)
	rec := &midTurnRecordingSession{}
	key := e.interactiveKeyForSessionKey(directPreemptTestKey)
	e.interactiveMu.Lock()
	e.interactiveStates[key] = &interactiveState{
		agentSession: rec, logicalSessionID: session.ID, midTurnReady: true,
	}
	e.interactiveMu.Unlock()

	if !e.injectUserMessageForBusySession(p, &Message{
		Platform: p.Name(), SessionKey: directPreemptTestKey, UserID: "ou_commander",
		MessageID: "human", Content: "HUMAN INPUT", ReplyCtx: tfContext{"chat", "", "root"},
	}, key, session, e.sessions) {
		t.Fatal("human input was not injected")
	}
	if row := e.queueSessionSnapshot()[directPreemptTestKey]; row.TurnSource != "human" {
		t.Fatalf("background turn carrying human input remains preemptible: %+v", row)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := remote.stopSession(ctx, queueSessionStopRequest{Project: "test", SessionKey: directPreemptTestKey,
		TurnStartedAt: started, Preempt: true,
	}); !errors.Is(err, errQueueTurnChanged) {
		t.Fatalf("stale background view was allowed to stop human input: %v", err)
	}
}

func TestQueueDirectPreemptActiveBatchInbox(t *testing.T) {
	e, p, a := qxEnv(t)
	c, _, stops := directPreemptTestCenter(t, e)
	c.spawn = func(f func()) { f() }
	if err := e.SetBatchInbox(BatchInboxConfig{ChannelPrefix: "test:chat:", SessionKey: directPreemptTestKey,
		Debounce: time.Nanosecond, MaxWait: time.Nanosecond, Prompt: "BATCH HOLD"}); err != nil {
		t.Fatal(err)
	}
	e.markPlatformReady(p)
	e.ReceiveMessage(p, &Message{SessionKey: "test:chat:sender", Platform: "test", MessageID: "batch-record",
		UserID: "sender", Content: "durable record", ReplyCtx: tfContext{"chat", "", "root"}})
	done := make(chan struct{})
	go func() { defer close(done); e.runBatchInbox() }()
	old := tfNext(t, a, "BATCH HOLD").s
	id := postDirectPreemptTestOrder(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.step(ctx)
	if stops.Load() != 1 || old.Alive() {
		t.Fatalf("batch turn was not stopped: alive=%v stop calls=%d", old.Alive(), stops.Load())
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("preempted batch did not exit")
	}
	got := e.batchInbox.status()
	if got["running"] != false || got["in_flight"] != 0 || got["paused"] != true || got["pending"] != 1 {
		t.Fatalf("preempted batch should retain its records without automatic retry: %+v", got)
	}
	c.step(ctx)
	tfNext(t, a, "NEW ORDER").s.finish("NEW-DONE")
	tfWait(t, func() bool { return c.lookup(id).Status == queueStatusDone })
	qxIdle(t, e, directPreemptTestKey)
}

func TestQueueDirectPreemptHandsBackToStallAfterExhaustionAndStalledHuman(t *testing.T) {
	t.Run("exhausted_timer_hands_back_to_stall", func(t *testing.T) {
		env := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		old := env.clock
		env.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey,
			State: "busy", TurnSource: "timer", TurnStartedAt: &old, LastEventAt: &old,
		}
		var preemptCalls, stallStopCalls int
		env.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls++
				return errors.New("executor unavailable")
			}
			stallStopCalls++
			env.idle(qcProject, qcKey)
			return nil
		}
		env.mustEnqueue("preempt-exhaust", func(req *queueEnqueueRequest) {
			req.Preempt = true
			req.Source = &queueSource{Instance: "vps", Project: "commander", SessionKey: "feishu:oc_target:ou_cmd"}
		})
		for range queueDirectPreemptMaxAttempts {
			env.c.step(ctx)
			env.advance(env.c.tick)
		}
		if preemptCalls != queueDirectPreemptMaxAttempts || stallStopCalls != 0 {
			t.Fatalf("after exhaustion: preempt=%d stall=%d", preemptCalls, stallStopCalls)
		}
		env.advance(env.c.stopAfter + time.Second)
		env.c.step(ctx)
		if stallStopCalls != 1 {
			t.Fatalf("exhausted direct preempt shielded stall stop: stallCalls=%d", stallStopCalls)
		}
		env.c.mu.Lock()
		var warned bool
		for _, it := range env.c.items {
			if strings.HasPrefix(it.IdempotencyKey, sessionStallReceiptPrefix) {
				warned = true
			}
		}
		env.c.mu.Unlock()
		if !warned {
			t.Fatal("exhausted direct preempt shielded stall warning")
		}
	})

	t.Run("preempt_order_waiting_on_stalled_human", func(t *testing.T) {
		env := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		old := env.clock
		env.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey,
			State: "busy", TurnSource: "human", TurnStartedAt: &old, LastEventAt: &old,
		}
		var preemptCalls, stallStopCalls int
		var stallReq queueSessionStopRequest
		env.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls++
				return errors.New("unexpected direct preempt for human")
			}
			stallStopCalls++
			stallReq = req
			return nil
		}
		env.mustEnqueue("preempt-wait-human", func(req *queueEnqueueRequest) { req.Preempt = true })
		env.c.step(ctx)
		if preemptCalls != 0 || stallStopCalls != 0 {
			t.Fatalf("unexpected early stop: preempt=%d stall=%d", preemptCalls, stallStopCalls)
		}
		env.advance(env.c.stopAfter + time.Second)
		env.c.step(ctx)
		if preemptCalls != 0 || stallStopCalls != 1 || stallReq.Preempt || !stallReq.LastEventAt.Equal(old) {
			t.Fatalf("stalled human behind preempt order did not trigger stopAfter: preempt=%d stall=%d req=%+v",
				preemptCalls, stallStopCalls, stallReq)
		}
	})
}

func TestQueueDirectPreemptIgnoresStaleQueueAndHumanAtEnqueue(t *testing.T) {
	t.Run("stale_queue_row_does_not_fence_new_timer", func(t *testing.T) {
		env := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		oldQueueTs := env.clock
		env.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey,
			State: "busy", ItemID: "q_finished_old", TurnSource: "center",
			TurnStartedAt: &oldQueueTs, LastEventAt: &oldQueueTs,
		}
		id := env.mustEnqueue("preempt-after-queue", func(req *queueEnqueueRequest) { req.Preempt = true })
		got := env.c.lookup(id)
		if got.PreemptTurnStartedAt != nil {
			t.Fatalf("enqueue bound stale queue item timestamp: %+v", got)
		}
		for _, h := range got.History {
			if strings.Contains(h.Note, "direct turn preempt targeted") {
				t.Fatalf("unexpected targeting history for queue row: %+v", h)
			}
		}
		env.advance(time.Second)
		timerTs := env.clock
		env.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey,
			State: "busy", ItemID: "", TurnSource: "timer",
			TurnStartedAt: &timerTs, LastEventAt: &timerTs,
		}
		var stopped []queueSessionStopRequest
		env.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			stopped = append(stopped, req)
			env.idle(qcProject, qcKey)
			return nil
		}
		env.c.step(ctx)
		if len(stopped) != 1 || !stopped[0].Preempt || !stopped[0].TurnStartedAt.Equal(timerTs) {
			t.Fatalf("new timer after stale queue cache was not preempted: %+v", stopped)
		}
	})

	t.Run("human_row_at_enqueue_not_targeted", func(t *testing.T) {
		env := newQCEnv(t, t.TempDir())
		humanTs := env.clock
		env.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey,
			State: "busy", ItemID: "", TurnSource: "human",
			TurnStartedAt: &humanTs, LastEventAt: &humanTs,
		}
		id := env.mustEnqueue("preempt-while-human", func(req *queueEnqueueRequest) { req.Preempt = true })
		got := env.c.lookup(id)
		if got.PreemptTurnStartedAt != nil {
			t.Fatalf("enqueue bound human turn timestamp: %+v", got)
		}
		for _, h := range got.History {
			if strings.Contains(h.Note, "direct turn preempt targeted") {
				t.Fatalf("misleading targeting history for human row: %+v", h)
			}
		}
	})
}

func TestQueueDirectPreemptQueuedFollowupDoesNotFailCompletedFirstTurn(t *testing.T) {
	e, p, a := qxEnv(t)
	c, _, stops := directPreemptTestCenter(t, e)
	c.spawn = func(f func()) { f() }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	firstEnded := make(chan error, 1)
	go func() { firstEnded <- e.ExecuteHeartbeat(directPreemptTestKey, "FIRST TURN", true) }()
	first := tfNext(t, a, "FIRST TURN").s
	firstRow := e.queueSessionSnapshot()[directPreemptTestKey]
	if firstRow.TurnStartedAt == nil {
		t.Fatalf("missing first turn start: %+v", firstRow)
	}

	key := e.interactiveKeyForSessionKey(directPreemptTestKey)
	e.interactiveMu.Lock()
	state := e.interactiveStates[key]
	e.interactiveMu.Unlock()
	if state == nil {
		t.Fatal("missing interactive state for running heartbeat")
	}
	state.mu.Lock()
	state.pendingMessages = append(state.pendingMessages, queuedMessage{
		platform: p, replyCtx: tfContext{"chat", "", "root"},
		content: "FOLLOWUP TIMER", userID: "timer", messageID: "queued-timer",
		msgPlatform: "test", msgSessionKey: directPreemptTestKey,
	})
	state.mu.Unlock()

	first.finish("FIRST-DONE")
	followup := tfNext(t, a, "FOLLOWUP TIMER").s
	tfWait(t, func() bool {
		row := e.queueSessionSnapshot()[directPreemptTestKey]
		return row.TurnStartedAt != nil && row.TurnStartedAt.After(*firstRow.TurnStartedAt) && row.TurnSource == "timer"
	})

	id := postDirectPreemptTestOrder(t, c)
	c.step(ctx)
	if stops.Load() != 1 || followup.Alive() {
		t.Fatalf("queued followup timer was not preempted: alive=%v stops=%d", followup.Alive(), stops.Load())
	}
	if err := <-firstEnded; err != nil {
		t.Fatalf("completed first turn misattributed followup preempt error: %v", err)
	}
	c.step(ctx)
	tfNext(t, a, "NEW ORDER").s.finish("NEW-DONE")
	tfWait(t, func() bool { return c.lookup(id).Status == queueStatusDone })
	qxIdle(t, e, directPreemptTestKey)
}

func TestQueueDirectPreemptProtectsPendingMessages(t *testing.T) {
	for _, tc := range []struct {
		name      string
		pendingID string
		wantStop  bool
	}{
		{name: "human_user", pendingID: "ou_commander", wantStop: false},
		{name: "web_admin", pendingID: "web-admin", wantStop: false},
		{name: "timer_only", pendingID: "timer", wantStop: true},
		{name: "cron_only", pendingID: "cron", wantStop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, a := qxEnv(t)
			_, remote, _ := directPreemptTestCenter(t, e)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			ended := make(chan error, 1)
			go func() { ended <- e.ExecuteHeartbeat(directPreemptTestKey, "HEARTBEAT PENDING", true) }()
			old := tfNext(t, a, "HEARTBEAT PENDING").s
			row := e.queueSessionSnapshot()[directPreemptTestKey]

			key := e.interactiveKeyForSessionKey(directPreemptTestKey)
			e.interactiveMu.Lock()
			state := e.interactiveStates[key]
			e.interactiveMu.Unlock()
			state.mu.Lock()
			state.pendingMessages = append(state.pendingMessages, queuedMessage{
				platform: p, replyCtx: tfContext{"chat", "", "root"},
				content: "QUEUED MSG", userID: tc.pendingID, messageID: "queued-1",
				msgPlatform: "test", msgSessionKey: directPreemptTestKey,
			})
			state.mu.Unlock()

			err := remote.stopSession(ctx, queueSessionStopRequest{
				Project: "test", SessionKey: directPreemptTestKey,
				TurnStartedAt: *row.TurnStartedAt, Preempt: true,
			})
			if tc.wantStop {
				if err != nil {
					t.Fatalf("expected non-human pendingMessages to allow preempt, got %v", err)
				}
				if old.Alive() {
					t.Fatal("expected backend closed on preempt")
				}
				if gotErr := <-ended; !errors.Is(gotErr, errDirectTurnPreempted) {
					t.Fatalf("preempted heartbeat outcome: %v", gotErr)
				}
				qxIdle(t, e, directPreemptTestKey)
				return
			}
			if !errors.Is(err, errQueueTurnChanged) {
				t.Fatalf("expected 409 errQueueTurnChanged for pending %s, got %v", tc.pendingID, err)
			}
			if !old.Alive() {
				t.Fatal("backend closed despite queued human input")
			}
			old.finish("HB-DONE")
			tfNext(t, a, "QUEUED MSG").s.finish("HUMAN-QUEUED-DONE")
			if gotErr := <-ended; gotErr != nil {
				t.Fatalf("protected heartbeat returned unexpected error: %v", gotErr)
			}
			qxIdle(t, e, directPreemptTestKey)
		})
	}
}

func TestQueueDirectPreemptMissingFieldsBadRequestMessage(t *testing.T) {
	e, _, _ := qxEnv(t)
	api := &APIServer{engines: map[string]*Engine{"test": e}}
	x := newQueueExecutor(api, context.Background(), nil)

	// Preempt=true missing fields must mention project/session_key/turn_started_at and NOT last_event_at.
	reqPreempt := httptest.NewRequest(http.MethodPost, "/x/sessions/stop", strings.NewReader(`{"project":"test","preempt":true}`))
	recPreempt := httptest.NewRecorder()
	x.serveSessionStop(recPreempt, reqPreempt)
	if recPreempt.Code != http.StatusBadRequest {
		t.Fatalf("preempt missing fields status = %d, want 400 (body=%q)", recPreempt.Code, recPreempt.Body.String())
	}
	bodyPreempt := recPreempt.Body.String()
	if !strings.Contains(bodyPreempt, "project, session_key and turn_started_at are required") || strings.Contains(bodyPreempt, "last_event_at") {
		t.Fatalf("unexpected preempt 400 body: %q", bodyPreempt)
	}

	// Negative control: Preempt=false missing fields MUST mention last_event_at.
	reqStall := httptest.NewRequest(http.MethodPost, "/x/sessions/stop", strings.NewReader(`{"project":"test","preempt":false}`))
	recStall := httptest.NewRecorder()
	x.serveSessionStop(recStall, reqStall)
	if recStall.Code != http.StatusBadRequest {
		t.Fatalf("non-preempt missing fields status = %d, want 400 (body=%q)", recStall.Code, recStall.Body.String())
	}
	if !strings.Contains(recStall.Body.String(), "last_event_at") {
		t.Fatalf("expected non-preempt 400 body to mention last_event_at, got: %q", recStall.Body.String())
	}
}

func TestQueueDirectPreemptRebaseGuards(t *testing.T) {
	t.Run("inflight direct preempt blocks new_session enqueue until finished", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		lane := qcLocal + "\x00" + qcProject + "\x00" + qcKey
		e.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		e.c.mu.Lock()
		e.c.directPreempts[lane] = queueDirectPreempt{startedAt: e.c.now(), inFlight: true}
		e.c.mu.Unlock()

		_, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "new-session-during-direct-preempt",
			Title:          "blocked new session",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run fresh",
			NewSession:     true,
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		})
		if code != http.StatusConflict || err == nil {
			t.Fatalf("new_session during inflight direct preempt = HTTP %d %v, want 409", code, err)
		}

		e.c.mu.Lock()
		delete(e.c.directPreempts, lane)
		e.c.mu.Unlock()
		if _, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "new-session-after-direct-preempt",
			Title:          "admitted new session",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run fresh",
			NewSession:     true,
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		}); code != http.StatusCreated || err != nil {
			t.Fatalf("new_session after direct preempt cleared = HTTP %d %v, want 201", code, err)
		}
	})

	t.Run("fallback executor switch clears stale direct preempt state", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		target := queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey}
		now := e.c.now()
		started := now.Add(-time.Minute)
		it := &queueItem{
			ID:                   "q_fb_preempt",
			IdempotencyKey:       "cron:fb-preempt:20261212T1800",
			Kind:                 queueKindOrder,
			Status:               queueStatusRunning,
			Preempt:              true,
			PreemptTurnStartedAt: &started,
			PreemptAttempts:      1,
			PreemptAttemptedAt:   &now,
			PrimaryExecutor:      &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
			FallbackExecutors:    []queueSource{target},
			DispatchedAt:         &started,
			StartedAt:            &started,
		}
		it.assign(it.PrimaryExecutor)
		e.c.mu.Lock()
		e.c.items[it.ID] = it
		views := map[string]queueView{
			qcLocal: {Known: true, Reachable: false},
			"backup": {
				Known:     true,
				Reachable: true,
				FetchedAt: &now,
				Sessions:  []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}},
			},
		}
		handled, err := e.c.failOrFallbackLocked(it, views, "lost-finish: executor unreachable", "offline", "", "")
		got := e.c.items[it.ID].clone()
		e.c.mu.Unlock()
		if err != nil || !handled {
			t.Fatalf("failOrFallbackLocked = handled=%t err=%v, want handled=true nil", handled, err)
		}
		if got.Instance != "backup" || got.Preempt || got.PreemptTurnStartedAt != nil || got.PreemptAttempts != 0 {
			t.Fatalf("expected direct preempt cleared on fallback lane switch, got %+v", got)
		}
	})

	t.Run("enqueue fallback switch clears direct preempt and does not preempt backup lane", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		now := e.c.now()
		started := now.Add(-10 * time.Second)
		e.c.views = func() map[string]queueView {
			cur := e.c.now()
			return map[string]queueView{
				qcLocal: {Known: true, Reachable: false, UnreachableSince: &started},
				"backup": {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions: []queueSession{{
						Project:       qcProject,
						SessionKey:    qcKey,
						State:         "busy",
						TurnSource:    "timer",
						TurnStartedAt: &started,
						LastEventAt:   &started,
					}},
				},
			}
		}
		preemptCalls := 0
		e.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls++
			}
			return nil
		}
		res, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey:    "cron:enq-fb-preempt:20261212T1800",
			Title:             "fallback enqueue preempt",
			Line:              "L1",
			Owner:             "o1",
			RegisteredBy:      "b1",
			Prompt:            "run patrol",
			Preempt:           true,
			Executor:          &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
			FallbackExecutors: []queueSource{{Instance: "backup", Project: qcProject, SessionKey: qcKey}},
		})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue = HTTP %d %v", code, err)
		}
		got := e.c.lookup(res.ID)
		if got.Instance != "backup" || got.Preempt || got.PreemptTurnStartedAt != nil || got.PreemptAttempts != 0 {
			t.Fatalf("expected direct preempt cleared on enqueue fallback switch, got %+v", got)
		}
		e.c.step(ctx)
		if preemptCalls != 0 {
			t.Fatalf("fallback-switched item preempted backup lane: calls=%d", preemptCalls)
		}
	})

	t.Run("busyCronPrefix and halted fallback group block direct preempt", func(t *testing.T) {
		ctx := context.Background()
		// (a) Same cron prefix already running on backup blocks direct preempt on primary.
		e1 := newQCEnv(t, t.TempDir())
		started := e1.c.now().Add(-10 * time.Second)
		e1.c.views = func() map[string]queueView {
			cur := e1.c.now()
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions: []queueSession{{
						Project:       qcProject,
						SessionKey:    qcKey,
						State:         "busy",
						TurnSource:    "timer",
						TurnStartedAt: &started,
						LastEventAt:   &started,
					}},
				},
				"backup": {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions:  []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}},
				},
			}
		}
		preemptCalls := 0
		e1.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls++
			}
			return nil
		}
		// Start first cron run on backup.
		r1, code, err := e1.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "cron:shared-job:20261212T1700",
			Title:          "running on backup",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run 1",
			Executor:       &queueSource{Instance: "backup", Project: qcProject, SessionKey: qcKey},
		})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue r1 = HTTP %d %v", code, err)
		}
		e1.c.step(ctx)
		if e1.status(r1.ID) != queueStatusRunning {
			t.Fatalf("r1 not running: %s", e1.status(r1.ID))
		}
		// Enqueue second cron run on primary with Preempt=true.
		if _, code, err := e1.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "cron:shared-job:20261212T1730",
			Title:          "queued on primary",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run 2",
			Preempt:        true,
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		}); code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue r2 = HTTP %d %v", code, err)
		}
		e1.c.step(ctx)
		if preemptCalls != 0 {
			t.Fatalf("busyCronPrefix item preempted primary timer: calls=%d", preemptCalls)
		}

		// (b) Halted fallback primary group blocks direct preempt via claimDirectPreemptLocked -> isItemGroupHalted,
		// even when the active fallback target lane itself (qcKey) is NOT halted.
		e2 := newQCEnv(t, t.TempDir())
		started2 := e2.c.now().Add(-10 * time.Second)
		primaryHaltedKey := "feishu:oc_primary_halted:ou_u"
		e2.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project:       qcProject,
			SessionKey:    qcKey,
			State:         "busy",
			TurnSource:    "timer",
			TurnStartedAt: &started2,
			LastEventAt:   &started2,
		}
		e2.c.views = func() map[string]queueView {
			cur := e2.c.now()
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions:  []queueSession{{Project: qcProject, SessionKey: primaryHaltedKey, State: "idle"}},
				},
				"backup": {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions:  []queueSession{e2.rows[qcProject+"\x00"+qcKey]},
				},
			}
		}
		primaryHalted := true
		e2.c.halt = func(sessionKey string) (bool, error) {
			return primaryHalted && sessionKey == primaryHaltedKey, nil
		}
		preemptCalls2 := 0
		e2.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls2++
			}
			return nil
		}
		itHalted := &queueItem{
			ID:                "q_halted_preempt",
			IdempotencyKey:    "cron:halted-job:20261212T1800",
			Kind:              queueKindOrder,
			Status:            queueStatusQueued,
			Priority:          "P1",
			Preempt:           true,
			PrimaryExecutor:   &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: primaryHaltedKey},
			FallbackExecutors: []queueSource{{Instance: "backup", Project: qcProject, SessionKey: qcKey}},
		}
		itHalted.assign(&itHalted.FallbackExecutors[0])
		e2.c.mu.Lock()
		e2.c.items[itHalted.ID] = itHalted
		e2.c.mu.Unlock()
		e2.c.step(ctx)
		if preemptCalls2 != 0 {
			t.Fatalf("halted fallback primary group item preempted background turn on backup lane: calls=%d", preemptCalls2)
		}
		// Positive control: once the primary group halt is lifted, direct preempt proceeds on backup lane.
		primaryHalted = false
		e2.c.step(ctx)
		if preemptCalls2 != 1 {
			t.Fatalf("expected direct preempt after primary group halt lifted, calls=%d", preemptCalls2)
		}
	})

	t.Run("accepted direct preempt hands back to stall after grace if turn remains stuck", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		old := e.clock
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey,
			State: "busy", TurnSource: "timer", TurnStartedAt: &old, LastEventAt: &old,
		}
		var preemptCalls, stallStopCalls int
		e.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls++
				return nil // accepted, yet turn stays stuck busy
			}
			stallStopCalls++
			e.idle(qcProject, qcKey)
			return nil
		}
		e.mustEnqueue("preempt-accepted-stuck", func(req *queueEnqueueRequest) { req.Preempt = true })
		e.c.step(ctx)
		if preemptCalls != 1 || stallStopCalls != 0 {
			t.Fatalf("after accepted preempt: preempt=%d stall=%d", preemptCalls, stallStopCalls)
		}
		// Advance past grace + stopAfter while session remains stuck with same TurnStartedAt.
		e.advance(e.c.stopAfter + e.c.tick + time.Second)
		e.c.step(ctx)
		if preemptCalls != 1 || stallStopCalls != 1 {
			t.Fatalf("accepted direct preempt permanently shielded stall: preempt=%d stall=%d", preemptCalls, stallStopCalls)
		}
	})

	t.Run("stopSession preempt teardown timeout returns 504 and error", func(t *testing.T) {
		e, _, a := qxEnv(t)
		sess := e.sessions.GetOrCreateActive(directPreemptTestKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		defer sess.Unlock()
		started := time.Now().UTC().Add(-time.Second)
		sess.setQueueTurn(started, "timer", "", 0)
		iKey := e.interactiveKeyForSessionKey(directPreemptTestKey)
		agentSess, err := a.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		state := &interactiveState{agentSession: agentSess, logicalSessionID: sess.ID, stopCh: make(chan struct{})}
		e.interactiveMu.Lock()
		e.interactiveStates[iKey] = state
		e.interactiveMu.Unlock()

		api := &APIServer{engines: map[string]*Engine{"test": e}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		code, err := exec.stopSession(ctx, queueSessionStopRequest{
			Project:       "test",
			SessionKey:    directPreemptTestKey,
			TurnStartedAt: started,
			Preempt:       true,
		})
		if code != http.StatusGatewayTimeout || err == nil {
			t.Fatalf("stopSession teardown timeout = HTTP %d %v, want 504 + error", code, err)
		}
	})

	t.Run("enqueue without executor 400, patch lane switch clears preempt, stopSession 423 and 409", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		if _, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "preempt-no-exec",
			Title:          "no exec",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run",
			Preempt:        true,
		}); code != http.StatusBadRequest || err == nil {
			t.Fatalf("enqueue Preempt without executor = HTTP %d %v, want 400", code, err)
		}

		// Patch changing lane clears Preempt fields.
		now := e.c.now()
		started := now.Add(-5 * time.Second)
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			TurnSource: "timer", TurnStartedAt: &started, LastEventAt: &started,
		}
		e.c.views = func() map[string]queueView {
			cur := e.c.now()
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions: []queueSession{
						e.rows[qcProject+"\x00"+qcKey],
						{Project: qcProject, SessionKey: "feishu:oc_other:ou_u", State: "idle"},
					},
				},
			}
		}
		id := e.mustEnqueue("preempt-patch-lane", func(req *queueEnqueueRequest) { req.Preempt = true })
		if got := e.c.lookup(id); !got.Preempt || got.PreemptTurnStartedAt == nil {
			t.Fatalf("expected targeted preempt before patch: %+v", got)
		}
		newExec, _ := json.Marshal(queueSource{Instance: qcLocal, Project: qcProject, SessionKey: "feishu:oc_other:ou_u"})
		patched, code, err := e.c.patch(id, queuePatchRequest{Executor: newExec})
		if code != http.StatusOK || err != nil {
			t.Fatalf("patch lane switch = HTTP %d %v", code, err)
		}
		if patched.Preempt || patched.PreemptTurnStartedAt != nil || patched.PreemptAttempts != 0 {
			t.Fatalf("patch lane switch did not clear direct preempt: %+v", patched)
		}

		// stopSession: idle returns 409, halted group returns 423.
		eng, _, _ := qxEnv(t)
		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }
		if code, err := exec.stopSession(context.Background(), queueSessionStopRequest{
			Project: "test", SessionKey: directPreemptTestKey, TurnStartedAt: time.Now().UTC(), Preempt: true,
		}); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("stopSession on idle session = HTTP %d %v, want 409 errQueueTurnChanged", code, err)
		}
		exec.halt = func(string) (bool, error) { return true, nil }
		if code, err := exec.stopSession(context.Background(), queueSessionStopRequest{
			Project: "test", SessionKey: directPreemptTestKey, TurnStartedAt: time.Now().UTC(), Preempt: true,
		}); code != http.StatusLocked || err == nil {
			t.Fatalf("stopSession on halted group = HTTP %d %v, want 423", code, err)
		}
	})

	t.Run("startup race blocks respawn and duplicate preempt stop", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		sess := eng.sessions.GetOrCreateActive(directPreemptTestKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		started := time.Now().UTC().Add(-time.Second)
		sess.setQueueTurn(started, "timer", "", 0)
		iKey := eng.interactiveKeyForSessionKey(directPreemptTestKey)
		oldAgentSess, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		oldState := &interactiveState{agentSession: oldAgentSess, logicalSessionID: sess.ID, stopCh: make(chan struct{})}
		eng.interactiveMu.Lock()
		eng.interactiveStates[iKey] = oldState
		eng.interactiveMu.Unlock()

		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }

		type stopRes struct {
			code int
			err  error
		}
		resCh := make(chan stopRes, 1)
		go func() {
			code, err := exec.stopSession(context.Background(), queueSessionStopRequest{
				Project:       "test",
				SessionKey:    directPreemptTestKey,
				TurnStartedAt: started,
				Preempt:       true,
			})
			resCh <- stopRes{code, err}
		}()
		waitFor(t, func() bool { return sess.isDirectPreempted() }, time.Second)

		// A concurrent retry while directPreemptDone is armed must not overwrite it.
		if code, err := exec.stopSession(context.Background(), queueSessionStopRequest{
			Project:       "test",
			SessionKey:    directPreemptTestKey,
			TurnStartedAt: started,
			Preempt:       true,
		}); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("duplicate stopSession = HTTP %d %v, want 409 errQueueTurnChanged", code, err)
		}

		// Direct turn arriving at startInteractiveStateWith must see directPreempted and refuse to spawn.
		st, err := eng.startInteractiveStateWith(iKey, p, nil, sess, eng.sessions, nil, directPreemptTestKey, interactiveStartOptions{})
		if st != nil || !errors.Is(err, errDirectTurnPreempted) {
			t.Fatalf("startInteractiveStateWith = (%v, %v), want (nil, errDirectTurnPreempted)", st, err)
		}

		// Releasing session lock unblocks the waiting preempt stop with 202.
		sess.Unlock()
		res := <-resCh
		if res.code != http.StatusAccepted || res.err != nil {
			t.Fatalf("first stopSession = HTTP %d %v, want 202 nil", res.code, res.err)
		}
	})

	t.Run("completed first turn does not return errDirectTurnPreempted if preempted during post-result wrapup", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		sess := eng.sessions.GetOrCreateActive(directPreemptTestKey)
		iKey := eng.interactiveKeyForSessionKey(directPreemptTestKey)
		as, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		state := &interactiveState{
			agentSession:     as,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "ctx",
			stopCh:           make(chan struct{}),
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[iKey] = state
		eng.interactiveMu.Unlock()

		sendDone := make(chan error, 1)
		errCh := make(chan error, 1)
		go func() {
			errCh <- eng.processInteractiveEvents(state, sess, eng.sessions, iKey, "m1", time.Now(), nil, sendDone, "ctx")
		}()

		as.(*tfSession).events <- Event{Type: EventText, Content: "completed reply"}
		as.(*tfSession).events <- Event{Type: EventResult, Content: "completed reply", Done: true}
		// Wait until EventResult marks lastTurnSucceeded, then simulate preempt arriving during pendingSend wait.
		waitFor(t, func() bool {
			state.mu.Lock()
			ok := state.lastTurnSucceeded
			state.mu.Unlock()
			return ok
		}, time.Second)
		state.mu.Lock()
		state.directPreempted = true
		state.mu.Unlock()
		sendDone <- nil

		if gotErr := <-errCh; gotErr != nil {
			t.Fatalf("completed first turn returned %v after late preempt, want nil", gotErr)
		}
	})

	t.Run("preempted EventError and channelClosed suppress error and partial assistant output", func(t *testing.T) {
		for _, mode := range []string{"event_error", "channel_closed"} {
			t.Run(mode, func(t *testing.T) {
				eng, p, ag := qxEnv(t)
				sess := eng.sessions.GetOrCreateActive(directPreemptTestKey)
				iKey := eng.interactiveKeyForSessionKey(directPreemptTestKey)
				as, err := ag.StartSession(context.Background(), "")
				if err != nil {
					t.Fatal(err)
				}
				state := &interactiveState{
					agentSession:     as,
					logicalSessionID: sess.ID,
					platform:         p,
					replyCtx:         "ctx",
					stopCh:           make(chan struct{}),
				}
				eng.interactiveMu.Lock()
				eng.interactiveStates[iKey] = state
				eng.interactiveMu.Unlock()

				errCh := make(chan error, 1)
				go func() {
					errCh <- eng.processInteractiveEvents(state, sess, eng.sessions, iKey, "m1", time.Now(), nil, nil, "ctx")
				}()

				qas := as.(*tfSession)
				qas.events <- Event{Type: EventText, Content: "partial secret output"}
				// Mark directPreempted without closing stopCh so select deterministically takes events branch.
				state.mu.Lock()
				state.directPreempted = true
				state.mu.Unlock()
				if mode == "event_error" {
					qas.events <- Event{Type: EventError, Error: errors.New("killed by preempt")}
				} else {
					_ = qas.Close()
				}

				if gotErr := <-errCh; !errors.Is(gotErr, errDirectTurnPreempted) {
					t.Fatalf("%s returned %v, want errDirectTurnPreempted", mode, gotErr)
				}
				for _, h := range sess.GetHistory(10) {
					if h.Role == "assistant" && strings.Contains(h.Content, "partial") {
						t.Fatalf("%s leaked partial assistant output into history: %+v", mode, h)
					}
				}
				if sent := p.getSent(); len(sent) != 0 {
					t.Fatalf("%s leaked platform message on preempt: %v", mode, sent)
				}
			})
		}
	})

	t.Run("queued human message upgrades TurnSource and preempt suppresses session reset notice", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		sess := eng.sessions.GetOrCreateActive(directPreemptTestKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		defer sess.Unlock()
		started := time.Now().UTC().Add(-time.Second)
		sess.setQueueTurn(started, "timer", "", 0)
		iKey := eng.interactiveKeyForSessionKey(directPreemptTestKey)
		as, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		state := &interactiveState{
			agentSession:     as,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "ctx",
			stopCh:           make(chan struct{}),
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[iKey] = state
		eng.interactiveMu.Unlock()

		// Queue a non-mute timer message first: TurnSource must stay "timer", and preempt must not emit "session reset".
		resTimer := eng.queueMessageForBusySessionResult(p, &Message{
			SessionKey: directPreemptTestKey,
			UserID:     "timer",
			Content:    "queued timer",
			ReplyCtx:   "ctx",
		}, iKey, nil)
		if resTimer != busyQueueQueued {
			t.Fatalf("queue timer = %v, want busyQueueQueued", resTimer)
		}
		if snap := eng.queueSessionSnapshot()[directPreemptTestKey]; snap.TurnSource != "timer" {
			t.Fatalf("TurnSource after timer queue = %q, want timer", snap.TurnSource)
		}

		// Preempt stop with only queued timer message must succeed without sending "session reset".
		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		exec := newQueueExecutor(api, context.Background(), nil)
		exec.halt = func(string) (bool, error) { return false, nil }
		p.clearSent()
		doneCh := make(chan int, 1)
		go func() {
			code, _ := exec.stopSession(context.Background(), queueSessionStopRequest{
				Project: "test", SessionKey: directPreemptTestKey, TurnStartedAt: started, Preempt: true,
			})
			doneCh <- code
		}()
		waitFor(t, func() bool { return sess.isDirectPreempted() }, time.Second)
		sess.Unlock()
		if code := <-doneCh; code != http.StatusAccepted {
			t.Fatalf("stopSession preempt with queued timer = HTTP %d, want 202", code)
		}
		for _, txt := range p.getSent() {
			if strings.Contains(txt, "session reset") {
				t.Fatalf("preempt emitted unwanted session reset notice: %q", txt)
			}
		}

		// Re-arm and queue a human message: TurnSource must immediately upgrade to "human".
		if !sess.TryLock() {
			t.Fatal("failed to re-lock test session")
		}
		sess.setQueueTurn(started, "timer", "", 0)
		as2, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		state2 := &interactiveState{
			agentSession:     as2,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "ctx",
			stopCh:           make(chan struct{}),
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[iKey] = state2
		eng.interactiveMu.Unlock()
		resHuman := eng.queueMessageForBusySessionResult(p, &Message{
			SessionKey: directPreemptTestKey,
			UserID:     "ou_real_human",
			Content:    "stop and look here",
			ReplyCtx:   "ctx",
		}, iKey, nil)
		if resHuman != busyQueueQueued {
			t.Fatalf("queue human = %v, want busyQueueQueued", resHuman)
		}
		if snap := eng.queueSessionSnapshot()[directPreemptTestKey]; snap.TurnSource != "human" {
			t.Fatalf("TurnSource after human queue = %q, want human", snap.TurnSource)
		}
	})

	t.Run("active cron direct preempt reserves busyCronPrefix within same step", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		now := e.c.now()
		started := now.Add(-5 * time.Second)
		e.c.views = func() map[string]queueView {
			cur := e.c.now()
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions: []queueSession{
						{
							Project: qcProject, SessionKey: qcKey, State: "busy",
							TurnSource: "timer", TurnStartedAt: &started, LastEventAt: &started,
						},
						{Project: qcProject, SessionKey: "feishu:oc_lane2:ou_u", State: "idle"},
					},
				},
			}
		}
		e.c.stopSession = func(_ context.Context, _ string, _ queueSessionStopRequest) error {
			return nil
		}
		// Earlier seq item on busy lane triggers direct preempt for cron:shared:.
		id1 := e.mustEnqueue("cron:shared:20261212T1800", func(req *queueEnqueueRequest) { req.Preempt = true })
		// Later seq item with same cron prefix on idle lane must NOT jump ahead in the same step.
		lane2 := queueSource{Instance: qcLocal, Project: qcProject, SessionKey: "feishu:oc_lane2:ou_u"}
		r2, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "cron:shared:20261212T1805",
			Title:          "cron 2",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "run 2",
			Executor:       &lane2,
		})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue cron 2 = HTTP %d %v", code, err)
		}
		e.c.step(context.Background())
		if got1 := e.c.lookup(id1); got1.PreemptAttempts != 1 {
			t.Fatalf("expected cron 1 to attempt preempt, got %+v", got1)
		}
		if got2 := e.c.lookup(r2.ID); got2.Status != queueStatusQueued {
			t.Fatalf("same-prefix cron 2 on idle lane jumped ahead during active preempt: %s", got2.Status)
		}
	})

	t.Run("waits_on_blocked_preempt_defers_target_binding_until_ready", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		t1 := e.c.now().Add(-10 * time.Second)
		t2 := e.c.now().Add(time.Minute)
		curTurn := &t1
		var stopped []time.Time
		e.c.views = func() map[string]queueView {
			cur := e.c.now()
			return map[string]queueView{
				qcLocal: {
					Known:     true,
					Reachable: true,
					FetchedAt: &cur,
					Sessions: []queueSession{{
						Project: qcProject, SessionKey: qcKey, State: "busy",
						TurnSource: "timer", TurnStartedAt: curTurn, LastEventAt: curTurn,
					}},
				},
			}
		}
		e.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			stopped = append(stopped, req.TurnStartedAt)
			return nil
		}

		// Prerequisite A (unassigned board item, still queued).
		dep, code, err := e.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "dag-dep-a",
			Title:          "dep A",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
		})
		if code != http.StatusCreated || err != nil {
			t.Fatalf("enqueue dep A = HTTP %d %v", code, err)
		}

		// Item B waits_on A and requests Preempt while unrelated turn T1 is running.
		waits := queueWaits{IDs: []string{dep.ID}}
		bID := e.mustEnqueue("dag-preempt-b", func(req *queueEnqueueRequest) {
			req.Preempt = true
			req.WaitsOn = &waits
		})
		if gotB := e.c.lookup(bID); gotB.PreemptTurnStartedAt != nil {
			t.Fatalf("waits_on blocked item bound T1 prematurely: %+v", gotB.PreemptTurnStartedAt)
		}

		// T1 finishes and later a new background turn T2 starts; now complete A.
		curTurn = &t2
		if _, code, err := e.c.patch(dep.ID, queuePatchRequest{
			State:  queueStatusDone,
			Reason: "A completed",
		}); code != http.StatusOK || err != nil {
			t.Fatalf("complete dep A = HTTP %d %v", code, err)
		}

		e.c.step(context.Background())
		if len(stopped) != 1 || !stopped[0].Equal(t2) {
			t.Fatalf("expected B to preempt T2 once A completed, stopped=%v", stopped)
		}
	})

	t.Run("drain_pending_clears_stale_center_queue_turn_and_keeps_human_behind_timer", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		qx := newQueueExecutor(api, context.Background(), nil)
		qx.halt = func(string) (bool, error) { return false, nil }
		sessKey := "test:chat:drain-clear"
		session := eng.sessions.GetOrCreateActive(sessKey)
		started := time.Now().UTC().Add(-time.Second)

		// Case 1: drainPendingMessages starts a queued timer after a center turn left state.queueTurn non-nil.
		as1, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		if !session.TryLock() {
			t.Fatal("failed to lock session 1")
		}
		state := &interactiveState{
			agentSession:     as1,
			logicalSessionID: session.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
			queueTurn:        &queueTurnObservation{}, // stale leftover from completed center turn
			pendingMessages: []queuedMessage{{
				platform:      p,
				replyCtx:      "reply",
				content:       "queued timer",
				userID:        "timer",
				messageID:     "m-timer",
				msgSessionKey: sessKey,
			}},
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[sessKey] = state
		eng.interactiveMu.Unlock()

		// Run drainPendingMessages in background; once timer starts, stopSession must succeed (not 409).
		drainDone := make(chan struct{})
		go func() {
			defer close(drainDone)
			eng.drainPendingMessages(state, session, eng.sessions, sessKey)
		}()

		var turnStart time.Time
		waitFor(t, func() bool {
			r, ok := eng.queueSessionSnapshot()[sessKey]
			if ok && r.TurnSource == "timer" && r.TurnStartedAt != nil {
				turnStart = *r.TurnStartedAt
				return true
			}
			return false
		}, 2*time.Second)
		code, err := qx.stopSession(context.Background(), queueSessionStopRequest{
			Project:       "test",
			SessionKey:    sessKey,
			TurnStartedAt: turnStart,
			Preempt:       true,
		})
		if code != http.StatusAccepted || err != nil {
			t.Fatalf("stopSession on drained timer = HTTP %d %v, want 202", code, err)
		}
		<-drainDone

		// Case 2: queued [timer, human] — popping timer while human remains queued keeps TurnSource="human".
		as2, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		sessKey2 := sessKey + "-2"
		session2 := eng.sessions.GetOrCreateActive(sessKey2)
		if !session2.TryLock() {
			t.Fatal("failed to lock session 2")
		}
		session2.setQueueTurn(started, "timer", "", time.Minute)
		state2 := &interactiveState{
			agentSession:     as2,
			logicalSessionID: session2.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
			pendingMessages: []queuedMessage{
				{platform: p, replyCtx: "reply", content: "queued timer", userID: "timer", messageID: "m1", msgSessionKey: sessKey2},
				{platform: p, replyCtx: "reply", content: "queued human", userID: "ou_human", messageID: "m2", msgSessionKey: sessKey2},
			},
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[sessKey2] = state2
		eng.interactiveMu.Unlock()

		drainDone2 := make(chan struct{})
		go func() {
			defer close(drainDone2)
			eng.drainPendingMessages(state2, session2, eng.sessions, sessKey2)
		}()

		waitFor(t, func() bool {
			state2.mu.Lock()
			remaining := len(state2.pendingMessages)
			state2.mu.Unlock()
			return remaining == 1
		}, 2*time.Second)
		if r := eng.queueSessionSnapshot()[sessKey2]; r.TurnSource != "human" {
			t.Fatalf("expected TurnSource=human while human message remains queued, got %q", r.TurnSource)
		}
		// Clean up state2.
		eng.stopInteractiveSession(sessKey2, p, "reply")
		<-drainDone2
	})

	t.Run("deferred backend FIFO human messages block preempt across queued scheduled turn", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		qx := newQueueExecutor(api, context.Background(), nil)
		qx.halt = func(string) (bool, error) { return false, nil }
		sessKey := "test:chat:deferred-fifo-protect"
		sess := eng.sessions.GetOrCreateActive(sessKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		defer sess.Unlock()

		baseAS, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		defAS := &deferredQueueTestSession{AgentSession: baseAS, pending: 1}
		started := time.Now().UTC().Add(-time.Second)
		sess.setQueueTurn(started, "timer", "", time.Minute)
		state := &interactiveState{
			agentSession:     defAS,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[sessKey] = state
		eng.interactiveMu.Unlock()

		// Even if TurnSource were "timer", stopSession(Preempt=true) must refuse with 409 while PendingMidTurnMessages() > 0.
		code, err := qx.stopSession(context.Background(), queueSessionStopRequest{
			Project:       "test",
			SessionKey:    sessKey,
			TurnStartedAt: started,
			Preempt:       true,
		})
		if code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("stopSession with deferred human FIFO = HTTP %d %v, want 409 errQueueTurnChanged", code, err)
		}

		// Also verify drainPendingMessages upgrades TurnSource to "human" when popping a scheduled message while FIFO is non-empty.
		sessKey2 := sessKey + "-drain"
		sess2 := eng.sessions.GetOrCreateActive(sessKey2)
		if !sess2.TryLock() {
			t.Fatal("failed to lock session 2")
		}
		state2 := &interactiveState{
			agentSession:     defAS,
			logicalSessionID: sess2.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
			pendingMessages: []queuedMessage{{
				platform:      p,
				replyCtx:      "reply",
				content:       "queued cron",
				userID:        "cron",
				messageID:     "m-cron",
				msgSessionKey: sessKey2,
			}},
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[sessKey2] = state2
		eng.interactiveMu.Unlock()

		drainDone := make(chan struct{})
		go func() {
			defer close(drainDone)
			eng.drainPendingMessages(state2, sess2, eng.sessions, sessKey2)
		}()
		waitFor(t, func() bool {
			state2.mu.Lock()
			rem := len(state2.pendingMessages)
			state2.mu.Unlock()
			return rem == 0
		}, 2*time.Second)
		if snap := eng.queueSessionSnapshot()[sessKey2]; snap.TurnSource != "human" {
			t.Fatalf("TurnSource after popping cron with deferred human FIFO = %q, want human", snap.TurnSource)
		}
		eng.stopInteractiveSession(sessKey2, p, "reply")
		<-drainDone
	})

	t.Run("drainPendingMessages exits silently when direct preempt hits before send", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		sessKey := "test:chat:drain-preempt-silent"
		sess := eng.sessions.GetOrCreateActive(sessKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		as, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		// Close backend so !as.Alive() would emit MsgError if directPreempted were not checked.
		_ = as.Close()
		turnDone := make(chan struct{})
		sess.mu.Lock()
		sess.directPreemptDone = turnDone
		sess.mu.Unlock()
		state := &interactiveState{
			agentSession:     as,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
			directPreempted:  true,
			pendingMessages: []queuedMessage{{
				platform:      p,
				replyCtx:      "reply",
				content:       "queued timer preempted before send",
				userID:        "timer",
				messageID:     "m-silent",
				msgSessionKey: sessKey,
			}},
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[sessKey] = state
		eng.interactiveMu.Unlock()
		p.clearSent()

		unlocked := eng.drainPendingMessages(state, sess, eng.sessions, sessKey)
		if !unlocked {
			sess.Unlock()
		}
		select {
		case <-turnDone:
		default:
			t.Fatal("expected directPreemptDone to be closed after silent drain exit")
		}
		if sent := p.getSent(); len(sent) != 0 {
			t.Fatalf("drainPendingMessages emitted error on directPreempted: %v", sent)
		}
		for _, h := range sess.GetHistory(10) {
			if strings.Contains(h.Content, "preempted before send") {
				t.Fatalf("drainPendingMessages polluted history on directPreempted: %+v", h)
			}
		}
	})

	t.Run("cmdPs upgrades TurnSource to human and blocks direct preempt", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		sess := eng.sessions.GetOrCreateActive(directPreemptTestKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		defer sess.Unlock()
		started := time.Now().UTC().Add(-time.Second)
		sess.setQueueTurn(started, "timer", "", time.Minute)
		as, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		iKey := eng.interactiveKeyForSessionKey(directPreemptTestKey)
		state := &interactiveState{
			agentSession:     as,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[iKey] = state
		eng.interactiveMu.Unlock()

		eng.cmdPs(p, &Message{SessionKey: directPreemptTestKey, UserID: "ou_human", ReplyCtx: "reply"}, []string{"also", "check", "this"})
		if snap := eng.queueSessionSnapshot()[directPreemptTestKey]; snap.TurnSource != "human" {
			t.Fatalf("TurnSource after cmdPs = %q, want human", snap.TurnSource)
		}
		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		qx := newQueueExecutor(api, context.Background(), nil)
		qx.halt = func(string) (bool, error) { return false, nil }
		if code, err := qx.stopSession(context.Background(), queueSessionStopRequest{
			Project:       "test",
			SessionKey:    directPreemptTestKey,
			TurnStartedAt: started,
			Preempt:       true,
		}); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("stopSession after cmdPs = HTTP %d %v, want 409 errQueueTurnChanged", code, err)
		}
	})

	t.Run("InjectToBusySession upgrades TurnSource to human and blocks direct preempt", func(t *testing.T) {
		eng, p, ag := qxEnv(t)
		sessKey := "test:chat:api-inject-protect"
		sess := eng.sessions.GetOrCreateActive(sessKey)
		if !sess.TryLock() {
			t.Fatal("failed to lock test session")
		}
		defer sess.Unlock()
		started := time.Now().UTC().Add(-time.Second)
		sess.setQueueTurn(started, "timer", "", time.Minute)
		baseAS, err := ag.StartSession(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		injectAS := &deferredQueueTestSession{AgentSession: baseAS}
		iKey := eng.interactiveKeyForSessionKey(sessKey)
		state := &interactiveState{
			agentSession:     injectAS,
			logicalSessionID: sess.ID,
			platform:         p,
			replyCtx:         "reply",
			stopCh:           make(chan struct{}),
			midTurnReady:     true,
		}
		eng.interactiveMu.Lock()
		eng.interactiveStates[iKey] = state
		eng.interactiveMu.Unlock()

		status, err := eng.InjectToBusySession(sessKey, "urgent operator override")
		if err != nil || status != InjectInjected {
			t.Fatalf("InjectToBusySession = (%q, %v), want (%q, nil)", status, err, InjectInjected)
		}
		if snap := eng.queueSessionSnapshot()[sessKey]; snap.TurnSource != "human" {
			t.Fatalf("TurnSource after InjectToBusySession = %q, want human", snap.TurnSource)
		}
		api := &APIServer{engines: map[string]*Engine{"test": eng}}
		qx := newQueueExecutor(api, context.Background(), nil)
		qx.halt = func(string) (bool, error) { return false, nil }
		if code, err := qx.stopSession(context.Background(), queueSessionStopRequest{
			Project:       "test",
			SessionKey:    sessKey,
			TurnStartedAt: started,
			Preempt:       true,
		}); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
			t.Fatalf("stopSession after InjectToBusySession = HTTP %d %v, want 409 errQueueTurnChanged", code, err)
		}
	})

	t.Run("speculative dispatch 409 requeue preserves Preempt for subsequent busy view", func(t *testing.T) {
		env := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		// Start with stale idle cached view so enqueue + step speculatively dispatch.
		env.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		var startCalls atomic.Int32
		env.c.startTurn = func(_ context.Context, _ string, _ queueTurnRequest) (queueTurnReport, int, error) {
			if startCalls.Add(1) == 1 {
				return queueTurnReport{}, http.StatusConflict, errors.New("busy")
			}
			return queueTurnReport{TurnID: "turn-2", StartedAt: env.c.now()}, http.StatusOK, nil
		}
		var preemptCalls atomic.Int32
		env.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls.Add(1)
			}
			return nil
		}
		item, code, err := env.c.enqueue(queueEnqueueRequest{
			IdempotencyKey: "speculative-409-preempt",
			Title:          "preempt after stale idle 409",
			Line:           "L1",
			Owner:          "o1",
			RegisteredBy:   "b1",
			Prompt:         "preempt after stale idle 409",
			Preempt:        true,
			Executor:       &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		})
		if err != nil || code != http.StatusCreated {
			t.Fatalf("enqueue failed: code=%d err=%v", code, err)
		}
		getItem := func() *queueItem {
			env.c.mu.Lock()
			defer env.c.mu.Unlock()
			if it := env.c.items[item.ID]; it != nil {
				return it.clone()
			}
			return nil
		}
		// Step 1: speculative dispatch on stale idle view gets HTTP 409 and requeues.
		env.c.step(ctx)
		waitFor(t, func() bool {
			got := getItem()
			return got != nil && got.Status == queueStatusQueued && startCalls.Load() == 1
		}, 2*time.Second)
		if got := getItem(); !got.Preempt {
			t.Fatalf("Preempt was cleared on speculative dispatch 409 requeue: %+v", got)
		}
		// Step 2: fleet view refreshes showing busy timer -> item must now preempt it.
		started := env.c.now().Add(-5 * time.Second)
		env.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			TurnSource: "timer", TurnStartedAt: &started, LastEventAt: &started,
		}
		env.c.step(ctx)
		waitFor(t, func() bool { return preemptCalls.Load() == 1 }, 2*time.Second)
		// Step 3: once idle again and startTurn succeeds (StartedAt != nil), Preempt must be cleared.
		env.rows[qcProject+"\x00"+qcKey] = queueSession{Project: qcProject, SessionKey: qcKey, State: "idle"}
		env.c.step(ctx)
		waitFor(t, func() bool {
			g := getItem()
			return g != nil && g.Status == queueStatusRunning && g.StartedAt != nil
		}, 2*time.Second)
		if gotStarted := getItem(); gotStarted.Preempt {
			t.Fatalf("Preempt remained true after item started: %+v", gotStarted)
		}
	})
}

type deferredQueueTestSession struct {
	AgentSession
	pending int
}

func (s *deferredQueueTestSession) SendMidTurn(string, string, []ImageAttachment, []FileAttachment) error {
	return nil
}

func (s *deferredQueueTestSession) EnqueueMidTurn(DeferredMessage) error {
	s.pending++
	return nil
}

func (s *deferredQueueTestSession) PendingMidTurnMessages() int {
	return s.pending
}

func (s *deferredQueueTestSession) ClearMidTurnMessages() int {
	n := s.pending
	s.pending = 0
	return n
}

func TestDirectPreemptClearedOnCronProbeFallbackLaneSwitch(t *testing.T) {
	e := offlineCron(t)
	ctx := context.Background()
	e.c.stallAfter = time.Minute
	started := e.clock.Add(-10 * time.Second)
	e.mu.Lock()
	e.nodes["n239"].rows["vps-haiku\x00feishu:oc_bugscan:ou_main"] = queueSession{
		Instance: "n239", Project: "vps-haiku", SessionKey: "feishu:oc_bugscan:ou_main",
		State: "busy", TurnSource: "timer", TurnStartedAt: &started, LastEventAt: &started,
	}
	e.mu.Unlock()
	var preemptCalls atomic.Int32
	e.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
		if req.Preempt {
			preemptCalls.Add(1)
		}
		return nil
	}
	req := cronFallbackReq(retryKey)
	req.Preempt = true
	res, code, err := e.c.enqueue(req)
	if err != nil || code != http.StatusCreated || res.Error != "" {
		t.Fatalf("enqueue cron fallback preempt = HTTP %d err=%v res=%+v", code, err, res)
	}
	id := res.ID
	// Simulate a direct preempt already targeted on the item's old lane.
	e.c.mu.Lock()
	stale := e.c.items[id].clone()
	if !stale.waitingForProbe() || !stale.Preempt {
		e.c.mu.Unlock()
		t.Fatalf("expected waiting-for-probe preempt item, got %+v", stale)
	}
	stale.PreemptTurnStartedAt = &started
	stale.PreemptAttempts = 1
	if err := e.c.commitLocked("simulate stale preempt target", stale); err != nil {
		e.c.mu.Unlock()
		t.Fatal(err)
	}
	e.c.mu.Unlock()
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
		e.setReachable("n239", true)
		return e.c.views()
	}
	e.advance(3 * time.Second)
	e.c.step(ctx)
	got := e.c.lookup(id)
	if got == nil || got.Instance != "n239" || got.Status != queueStatusQueued {
		t.Fatalf("cron probe did not switch item to backup lane: %+v", got)
	}
	if got.Preempt || got.PreemptTurnStartedAt != nil || got.PreemptAttempts != 0 || got.PreemptAttemptedAt != nil {
		t.Fatalf("lane switch kept stale direct preempt state: %+v", got)
	}
	if preemptCalls.Load() != 0 {
		t.Fatalf("lane switch preempted backup timer: calls=%d", preemptCalls.Load())
	}
	e.c.step(ctx)
	if preemptCalls.Load() != 0 {
		t.Fatalf("backup timer direct turn was preempted: calls=%d", preemptCalls.Load())
	}
	if sent := e.sentInstances(); len(sent) != 0 {
		t.Fatalf("queued item dispatched while backup timer busy: %v", sent)
	}
}

func TestDirectPreemptBlockedWhileCancelStopPending(t *testing.T) {
	t.Run("pending cancelled item blocks direct preempt until stop converges", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		e.c.stallAfter, e.c.stopAfter = time.Minute, 2*time.Minute
		started := e.clock.Add(-10 * time.Second)
		e.mu.Lock()
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			TurnSource: "timer", TurnStartedAt: &started, LastEventAt: &started,
		}
		e.mu.Unlock()
		var preemptCalls atomic.Int32
		e.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls.Add(1)
			}
			return nil
		}
		recheck := e.c.now().Add(5 * time.Second)
		pending := &queueItem{
			ID: "q_cancel_pending", IdempotencyKey: "cancel-pending", Kind: queueKindOrder,
			Status: queueStatusCancelled, Instance: qcLocal, Project: qcProject, SessionKey: qcKey,
			Attempt: "att-cancel", CancelStopPending: true, StopRecheckAfter: &recheck,
			Executor: &queueSource{Instance: qcLocal, Project: qcProject, SessionKey: qcKey},
		}
		e.c.mu.Lock()
		e.c.items[pending.ID] = pending
		e.c.mu.Unlock()
		preemptID := e.mustEnqueue("queued-after-cancel", func(req *queueEnqueueRequest) {
			req.Preempt = true
		})
		e.c.step(ctx)
		if preemptCalls.Load() != 0 || len(e.sentIDs()) != 0 {
			t.Fatalf("direct preempt or dispatch ran while CancelStopPending: preempt=%d sent=%v",
				preemptCalls.Load(), e.sentIDs())
		}
		if got := e.c.lookup(preemptID); got.Status != queueStatusQueued || !got.Preempt {
			t.Fatalf("queued preempt item mutated while blocked: %+v", got)
		}
		// Positive control: once the cancelled stop converges, direct preempt proceeds.
		e.advance(10 * time.Second)
		e.c.step(ctx)
		if preemptCalls.Load() != 1 {
			t.Fatalf("direct preempt did not resume after cancel converged: calls=%d", preemptCalls.Load())
		}
		if got := e.c.lookup(pending.ID); got.CancelStopPending || got.StopRecheckAfter != nil {
			t.Fatalf("cancelled stop did not converge: %+v", got)
		}
	})

	t.Run("cancel queued preempt item clears Preempt and ends cancelled", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		ctx := context.Background()
		e.c.stallAfter, e.c.stopAfter = time.Minute, 2*time.Minute
		started := e.clock.Add(-10 * time.Second)
		e.mu.Lock()
		e.rows[qcProject+"\x00"+qcKey] = queueSession{
			Project: qcProject, SessionKey: qcKey, State: "busy",
			TurnSource: "timer", TurnStartedAt: &started, LastEventAt: &started,
		}
		e.mu.Unlock()
		var preemptCalls atomic.Int32
		e.c.stopSession = func(_ context.Context, _ string, req queueSessionStopRequest) error {
			if req.Preempt {
				preemptCalls.Add(1)
			}
			return nil
		}
		id := e.mustEnqueue("cancel-queued-preempt", func(req *queueEnqueueRequest) {
			req.Preempt = true
		})
		if queued := e.c.lookup(id); !queued.Preempt || queued.PreemptTurnStartedAt == nil {
			t.Fatalf("expected targeted preempt before cancel: %+v", queued)
		}
		cancelled, code, err := e.c.cancel(id, "no longer needed")
		if code != http.StatusOK || err != nil {
			t.Fatalf("cancel preempt item = HTTP %d %v", code, err)
		}
		if cancelled.Status != queueStatusCancelled || cancelled.Preempt || cancelled.PreemptTurnStartedAt != nil ||
			cancelled.PreemptAttempts != 0 || cancelled.CancelStopPending {
			t.Fatalf("cancel did not clear pending preempt state: %+v", cancelled)
		}
		e.c.step(ctx)
		if preemptCalls.Load() != 0 || len(e.sentIDs()) != 0 {
			t.Fatalf("cancelled preempt item triggered work: preempt=%d sent=%v", preemptCalls.Load(), e.sentIDs())
		}
		if got := e.c.lookup(id); got.Status != queueStatusCancelled || got.Preempt {
			t.Fatalf("cancelled preempt item changed: %+v", got)
		}
	})
}

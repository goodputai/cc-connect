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

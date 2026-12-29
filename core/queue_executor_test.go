package core

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestQueueExecutorRejectsStopAlreadyStarted(t *testing.T) {
	at := time.Now()
	x := &queueExecutor{items: map[string]*queueExecution{"q_test": {
		request:     queueTurnRequest{Attempt: "attempt"},
		start:       queueTurnReport{TurnID: "turn"},
		observation: &queueTurnObservation{lastEventAt: at, stopStarted: true},
	}}}
	req := queueStopRequest{ItemID: "q_test", Attempt: "attempt", TurnID: "turn", LastEventAt: at}
	if code, err := x.stop(context.Background(), req); code != http.StatusConflict || !errors.Is(err, errQueueStopPending) {
		t.Fatalf("duplicate stop = HTTP %d %v; want 409 while prior stop is running", code, err)
	}
}

func orphanExecutorFixture(t *testing.T, backend AgentSession) (*queueExecutor, *interactiveState, queueStopRequest) {
	t.Helper()
	req := queueStopRequest{ItemID: "q", Attempt: "a", TurnID: "t", LastEventAt: time.Now().UTC()}
	o := &queueTurnObservation{lastEventAt: req.LastEventAt, ended: make(chan queueTurnReport, 1)}
	e := newTestEngine()
	state := &interactiveState{agentSession: backend, queueTurn: o, midTurnReady: true}
	e.interactiveStates[qcKey] = state
	x := newQueueExecutor(nil, t.Context(), nil)
	x.items[req.ItemID] = &queueExecution{
		request: queueTurnRequest{ItemID: req.ItemID, Attempt: req.Attempt, Project: qcProject, SessionKey: qcKey},
		start:   queueTurnReport{TurnID: req.TurnID}, observation: o, engine: e, key: qcKey, stopDone: make(chan struct{}),
	}
	return x, state, req
}

type orphanCancelSession struct {
	stubAgentSession
	current, cancelled string
	closed             bool
}

func (s *orphanCancelSession) CancelTurn() error { s.cancelled = s.current; return nil }
func (s *orphanCancelSession) Close() error      { s.closed = true; return nil }

func TestQueueOrphanStopCannotCancelSuccessor(t *testing.T) {
	s := &orphanCancelSession{current: "original"}
	x, state, req := orphanExecutorFixture(t, s)
	// The engine stops the reader after releasing the match lock. A backend
	// which resolves CancelTurn by current turn may already have advanced.
	sealed := false
	state.unsolicitedCancel = func() {
		sealed = state.isStopped()
		s.current = "successor"
	}
	if code, err := x.stop(t.Context(), req); code != http.StatusAccepted || err != nil {
		t.Fatalf("conditional stop = %d %v", code, err)
	}
	select {
	case <-x.items[req.ItemID].stopDone:
	case <-time.After(3 * time.Second):
		t.Fatal("matched backend never closed")
	}
	if !sealed || !s.closed || s.cancelled != "" {
		t.Fatalf("sealed before unlock = %v, closed = %v, cancelled = %q", sealed, s.closed, s.cancelled)
	}
}

func TestQueueOrphanExecutorRechecks(t *testing.T) {
	for _, change := range []string{"zero", "future", "finished", "halt", "halt-error", "missing"} {
		t.Run(change, func(t *testing.T) {
			x, state, req := orphanExecutorFixture(t, &stubAgentSession{})
			switch change {
			case "zero":
				state.queueTurn.lastEventAt, req.LastEventAt = time.Time{}, time.Time{}
			case "future":
				req.LastEventAt = req.LastEventAt.Add(time.Nanosecond)
			}
			checks := 0
			x.halt = func(string) (bool, error) {
				checks++
				if checks == 2 {
					switch change {
					case "missing":
						delete(x.items[req.ItemID].engine.interactiveStates, qcKey)
					case "finished":
						state.queueTurn.finish(queueReportDone, "", "done")
					case "halt":
						return true, nil
					case "halt-error":
						return false, errors.New("stop marker unavailable")
					}
				}
				return false, nil
			}
			if code, err := x.stop(t.Context(), req); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) || state.isStopped() {
				t.Fatalf("%s: stop = %d %v, halt checks = %d", change, code, err, checks)
			}
		})
	}
}

func TestQueueOrphanSteerInvalidatesInFlightStop(t *testing.T) {
	s := &midTurnRecordingSession{}
	x, state, stop := orphanExecutorFixture(t, s)
	steer := queueSteerTurnRequest{ItemID: stop.ItemID, queueSteerRecord: queueSteerRecord{
		Attempt: stop.Attempt, TurnID: stop.TurnID, queueSteerRequest: queueSteerRequest{Key: "k", Prompt: "continue"},
	}}
	// Deliver a previously dispatched steer between the two observation
	// checks, before the agent emits any event of its own.
	checks := 0
	x.halt = func(string) (bool, error) {
		checks++
		if checks == 1 {
			if code, err := x.steer(t.Context(), steer); code != http.StatusOK || err != nil {
				t.Errorf("steer = %d %v", code, err)
			}
		}
		return false, nil
	}
	if code, err := x.stop(t.Context(), stop); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) || checks != 2 || state.isStopped() {
		t.Fatalf("stale stop = %d %v, halt checks = %d", code, err, checks)
	}
	last := *x.applySessions(qcLocal, nil)[0].LastEventAt
	if !last.After(stop.LastEventAt) {
		t.Fatal("steer did not advance the event timestamp")
	}
	if code, err := x.steer(t.Context(), steer); code != http.StatusOK || err != nil || len(s.sent) != 1 || !x.applySessions(qcLocal, nil)[0].LastEventAt.Equal(last) {
		t.Fatal("steer replay changed the turn")
	}
	state.queueTurn.recordEvent(stop.LastEventAt)
	if !x.applySessions(qcLocal, nil)[0].LastEventAt.After(last) {
		t.Fatal("a late event restored a stale stop timestamp")
	}
}

func TestQueueOrphanSteerReplay(t *testing.T) {
	e := newQCEnv(t, t.TempDir())
	id := e.mustEnqueue("steer")
	e.c.step(t.Context())
	calls := 0
	e.c.steerTurn = func(context.Context, string, queueSteerTurnRequest) (int, error) {
		calls++
		return http.StatusOK, nil
	}
	req := queueSteerRequest{Key: "accepted", Prompt: "continue"}
	if _, code, err := e.c.steer(t.Context(), id, req); code != http.StatusOK || err != nil {
		t.Fatalf("initial steer = %d %v", code, err)
	}
	e.advance(e.c.turnTimeout)
	if got, code, err := e.c.steer(t.Context(), id, req); code != http.StatusOK || err != nil || got.State != queueSteerInjected {
		t.Fatalf("replay = %d %v %+v", code, err, got)
	}
	req.Key = "new"
	if _, code, err := e.c.steer(t.Context(), id, req); code != http.StatusConflict || err == nil || calls != 1 || len(e.c.lookup(id).Steers) != 1 {
		t.Fatalf("new steer after timeout = %d %v, calls = %d", code, err, calls)
	}
}

type qxReport struct {
	item, event string
	body        queueTurnReport
}

func qxEnv(t *testing.T) (*Engine, *tqPlatform, *tfAgent) {
	t.Helper()
	p := &tqPlatform{&tfPlatform{stubPlatformEngine: stubPlatformEngine{n: "test"}, limit: 4}}
	a := &tfAgent{started: make(chan tfStart, 32)}
	e := NewEngine("test", a, []Platform{p}, filepath.Join(t.TempDir(), "sessions.json"), LangEnglish)
	e.dataDir = t.TempDir()
	t.Cleanup(func() { _ = e.Stop() })
	return e, p, a
}

func qxIdle(t *testing.T, e *Engine, key string) {
	t.Helper()
	tfWait(t, func() bool { return e.queueSessionSnapshot()[key].State == "idle" })
}

// The executor opens a turn only on an idle session (202), answers 409 while
// that turn runs, and reports started/finished until the center acknowledges.
// Negative controls: drop the busy checks in accept (x.items scan and
// active.TryLock) and the second item gets 202 on a busy session; make
// reportUntilAcknowledged give up on the first error and the item is dropped
// before it is reported, so the repeat accept no longer returns the same turn.
func TestQueueExecutorTurnLifecycle(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, a, "MAIN").s.finish("MAIN-DONE")
	qxIdle(t, e, key)

	var mu sync.Mutex
	failures := 2
	reports := make(chan qxReport, 8)
	report := func(_ context.Context, item, event string, body queueTurnReport) error {
		mu.Lock()
		defer mu.Unlock()
		if event == "started" && failures > 0 {
			failures--
			return errors.New("center down")
		}
		reports <- qxReport{item, event, body}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, ctx, report)
	x.halt = func(string) (bool, error) { return false, nil }

	first := queueTurnRequest{ItemID: "q_1", Project: "test", SessionKey: key, Prompt: "ORDER-ONE"}
	start, code, err := x.accept(first)
	if code != http.StatusAccepted || err != nil || start.TurnID == "" {
		t.Fatalf("accept idle = %d %v %+v", code, err, start)
	}
	turn := tfNext(t, a, "ORDER-ONE")
	if again, code, _ := x.accept(first); code != http.StatusAccepted || again.TurnID != start.TurnID {
		t.Fatalf("repeat accept = %d %+v; want same turn", code, again)
	}
	second := queueTurnRequest{ItemID: "q_2", Project: "test", SessionKey: key, Prompt: "ORDER-TWO"}
	if _, code, _ := x.accept(second); code != http.StatusConflict {
		t.Fatalf("accept busy = %d; want 409", code)
	}
	if got := <-reports; got.event != "started" || got.item != "q_1" || got.body.TurnID != start.TurnID {
		t.Fatalf("first report = %+v", got)
	}
	rows := x.api.queueSessions("henry")
	if len(rows) != 1 || rows[0].State != "busy" || rows[0].ItemID != "q_1" {
		t.Fatalf("sessions while running = %+v", rows)
	}
	turn.s.finish("ORDER-ONE-DONE")
	got := <-reports
	if got.event != "finished" || got.body.Status != "done" || !strings.Contains(got.body.Tail, "ORDER-ONE-DONE") {
		t.Fatalf("finished report = %+v", got)
	}
	tfWait(t, func() bool {
		_, code, _ := x.accept(second)
		return code == http.StatusAccepted
	})
	tfNext(t, a, "ORDER-TWO").s.finish("ORDER-TWO-DONE")
	if got := <-reports; got.event != "started" || got.item != "q_2" {
		t.Fatalf("second started = %+v", got)
	}
	if got := <-reports; got.event != "finished" || got.item != "q_2" {
		t.Fatalf("second finished = %+v", got)
	}
	// Let the turn's session save land before TempDir cleanup.
	qxIdle(t, e, key)
	tfWait(t, func() bool { x.mu.Lock(); defer x.mu.Unlock(); return len(x.items) == 0 })
}

// Negative control: remove the halt or session lookup in accept and these
// requests start a turn (202) instead of being rejected.
func TestQueueExecutorRejects(t *testing.T) {
	e, p, a := qxEnv(t)
	const key = "test:chat:commander"
	e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN", UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, a, "MAIN").s.finish("MAIN-DONE")
	qxIdle(t, e, key)
	x := newQueueExecutor(&APIServer{engines: map[string]*Engine{"test": e}}, context.Background(),
		func(context.Context, string, string, queueTurnReport) error { return nil })
	halted := false
	x.halt = func(string) (bool, error) { return halted, nil }
	for _, tc := range []struct {
		name string
		req  queueTurnRequest
		halt bool
		want int
	}{
		{"missing prompt", queueTurnRequest{ItemID: "q", Project: "test", SessionKey: key}, false, http.StatusBadRequest},
		{"unknown project", queueTurnRequest{ItemID: "q", Project: "nope", SessionKey: key, Prompt: "x"}, false, http.StatusNotFound},
		{"unknown session", queueTurnRequest{ItemID: "q", Project: "test", SessionKey: "test:chat:other", Prompt: "x"}, false, http.StatusNotFound},
		{"halted group", queueTurnRequest{ItemID: "q", Project: "test", SessionKey: key, Prompt: "x"}, true, http.StatusLocked},
	} {
		halted = tc.halt
		if _, code, _ := x.accept(tc.req); code != tc.want {
			t.Errorf("%s: got %d; want %d", tc.name, code, tc.want)
		}
	}
}

type failingCancelSession struct {
	stubAgentSession
	closed chan struct{}
}

func (s *failingCancelSession) CancelTurn() error { return errors.New("cancel unsupported") }
func (s *failingCancelSession) Close() error      { close(s.closed); return nil }

// A queue stop whose CancelTurn fails must still close the agent session.
// The executor's match callback has side effects (stopStarted, decision), so
// the fallback must not call it a second time.
// Negative control: re-run match after re-locking and Close is never called.
func TestQueueStopFallsBackToCloseWhenCancelFails(t *testing.T) {
	e := newTestEngine()
	const key = "test:chat:queue"
	sess := &failingCancelSession{closed: make(chan struct{})}
	o := &queueTurnObservation{}
	e.interactiveStates[key] = &interactiveState{agentSession: sess, queueTurn: o}
	calls := 0
	stopDone := make(chan struct{})
	ok := e.stopInteractiveSessionMatching(key, true, func(state *interactiveState) bool {
		calls++
		return calls == 1 && state.queueTurn == o
	}, func() { close(stopDone) })
	if !ok || calls != 1 {
		t.Fatalf("stop = %v, match calls = %d; want true with one match", ok, calls)
	}
	select {
	case <-sess.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("agent session not closed after CancelTurn failed")
	}
	select {
	case <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("stop completion not signalled")
	}
	if _, still := e.interactiveStates[key]; still {
		t.Fatal("interactive state kept after fallback close")
	}
}

func TestQueueExecutorMuteSuppressesPromptAndReply(t *testing.T) {
	engine, platform, agent := qxEnv(t)
	const key = "test:chat:commander"
	engine.ReceiveMessage(platform, &Message{Platform: "test", SessionKey: key, MessageID: "MAIN", Content: "MAIN",
		UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
	tfNext(t, agent, "MAIN").s.finish("MAIN-DONE")
	qxIdle(t, engine, key)
	platform.clearSent()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reports := make(chan queueTurnReport, 1)
	api := &APIServer{engines: map[string]*Engine{"test": engine}}
	executor := newQueueExecutor(api, ctx, func(_ context.Context, _, event string, body queueTurnReport) error {
		if event == "finished" {
			reports <- body
		}
		return nil
	})
	executor.halt = func(string) (bool, error) { return false, nil }
	// Mute wins even if an HTTP caller explicitly asks for a prompt copy.
	req := queueTurnRequest{ItemID: "q_mute", Project: "test", SessionKey: key, Prompt: "MUTED-PROMPT", Mute: true, Visible: true}
	if _, code, err := executor.accept(req); code != http.StatusAccepted || err != nil {
		t.Fatalf("accept muted turn = HTTP %d %v", code, err)
	}
	tfNext(t, agent, req.Prompt).s.finish("MUTED-REPLY")
	select {
	case report := <-reports:
		if report.Status != queueReportDone || !strings.Contains(report.Tail, "MUTED-REPLY") {
			t.Fatalf("muted turn result: %+v", report)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("muted turn never reported completion")
	}
	qxIdle(t, engine, key)
	if got := platform.getSent(); len(got) != 0 {
		t.Fatalf("muted turn posted to chat: %q", got)
	}
}

type blockedOrphanSteer struct {
	midTurnRecordingSession
	entered, release chan struct{}
}

func (s *blockedOrphanSteer) SendMidTurn(string, string, []ImageAttachment, []FileAttachment) error {
	close(s.entered)
	<-s.release
	return nil
}

func TestQueueOrphanStopDuringBlockedInjection(t *testing.T) {
	s := &blockedOrphanSteer{entered: make(chan struct{}), release: make(chan struct{})}
	x, state, stop := orphanExecutorFixture(t, s)
	e := x.items[stop.ItemID].engine
	e.sessions.GetOrCreateActive(qcSrcKey)
	steer := queueSteerTurnRequest{ItemID: stop.ItemID, queueSteerRecord: queueSteerRecord{
		Attempt: stop.Attempt, TurnID: stop.TurnID, queueSteerRequest: queueSteerRequest{Key: "blocked", Prompt: "continue"},
	}}
	injected := make(chan int, 1)
	go func() { code, _ := x.steer(t.Context(), steer); injected <- code }()
	release := sync.OnceFunc(func() { close(s.release) })
	defer release()
	select {
	case <-s.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("steer never entered backend")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	code, err := x.stop(ctx, stop)
	// Even after the stop RPC returns, a waiter holding interactiveMu
	// would still block unrelated sessions until the injection completes.
	snapshot := make(chan string, 1)
	go func() { snapshot <- e.queueSessionSnapshot()[qcSrcKey].State }()
	select {
	case got := <-snapshot:
		if got != "idle" {
			t.Fatal("unrelated session unavailable", got)
		}
	case <-time.After(time.Second):
		t.Fatal("conditional stop blocked sibling session snapshot")
	}
	if code != http.StatusConflict || !errors.Is(err, errQueueSessionBusy) {
		t.Fatal("expected conflict during injection", code, err)
	}
	release()
	if <-injected != http.StatusOK || state.isStopped() {
		t.Fatal("interrupted active input")
	}
	if code, err := x.stop(t.Context(), stop); code != http.StatusConflict || !errors.Is(err, errQueueTurnChanged) {
		t.Fatal("expected stale stop after successful injection", code, err)
	}
}

func TestQueueOrphanStopWaitsForCloseAndRun(t *testing.T) {
	for _, tc := range []struct {
		name, status       string
		runFirst, shutdown bool
	}{
		{"failed", queueReportFailed, true, false},
		{"racing success", queueReportDone, false, false},
		{"shutdown", queueReportFailed, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newBlockingCloseSession("blocking")
				release := sync.OnceFunc(func() { close(s.releaseClose) })
				defer release()
				x, _, req := orphanExecutorFixture(t, s)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				x.ctx = ctx
				entry := x.items[req.ItemID]
				entry.runDone = make(chan struct{})
				entry.engine.sessions.GetOrCreateActive(qcSrcKey)
				var finished []string
				x.report = func(_ context.Context, _, event string, report queueTurnReport) error {
					if event == "finished" {
						finished = append(finished, report.Status)
					}
					return nil
				}
				go x.reportTurn(entry)
				if code, err := x.stop(ctx, req); code != http.StatusAccepted || err != nil {
					t.Fatal("stop", code, err)
				}
				<-s.closeStarted
				entry.observation.finish(tc.status, "", "result")
				if tc.runFirst {
					close(entry.runDone)
				}
				assertHeld := func() {
					t.Helper()
					time.Sleep(queueStopWait + time.Second)
					synctest.Wait()
					rows := x.applySessions(qcLocal, nil)
					if len(finished) != 0 || len(rows) != 1 || rows[0].ItemID != req.ItemID || !rows[0].StopStarted || rows[0].State != "busy" {
						t.Fatalf("premature release: reports=%v sessions=%+v", finished, rows)
					}
					if entry.engine.queueSessionSnapshot()[qcSrcKey].State != "idle" {
						t.Fatal("sibling unavailable during stop")
					}
				}
				assertHeld()
				if tc.shutdown {
					cancel()
					synctest.Wait()
					if len(finished) != 0 || len(x.applySessions(qcLocal, nil)) != 0 {
						t.Fatal("shutdown did not abandon pending report")
					}
					return
				}
				release()
				<-entry.stopDone
				if !tc.runFirst {
					assertHeld()
					close(entry.runDone)
				}
				synctest.Wait()
				if len(finished) != 1 || finished[0] != tc.status || len(x.applySessions(qcLocal, nil)) != 0 {
					t.Fatalf("unexpected result after exit: %v", finished)
				}
			})
		})
	}
}

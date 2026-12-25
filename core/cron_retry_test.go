package core

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const retryKey = "cron:daily-bug-scan:20261215T0310"

func offlineCron(t *testing.T) *fbEnv {
	t.Helper()
	e := newFBEnv(t)
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	return e
}

func TestCronRetryOfflineSnapshotDoesNotExhaustAtEnqueue(t *testing.T) {
	e := offlineCron(t)
	res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil || code != http.StatusCreated || res.Error != "" || len(e.notes) != 0 || e.c.lookup(res.ID).Executor == nil {
		t.Fatalf("offline snapshot caused premature failure: HTTP %d err=%v response=%+v alerts=%v", code, err, res, e.notes)
	}
}

func enqueueOfflineCron(t *testing.T, e *fbEnv) string {
	t.Helper()
	res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil || code != http.StatusCreated || res.Error != "" || !e.c.lookup(res.ID).waitingForProbe() {
		t.Fatalf("enqueue offline: HTTP %d err=%v res=%+v", code, err, res)
	}
	return res.ID
}

func TestCronRetryProbeRecoversWithoutPeriodicPoll(t *testing.T) {
	for _, tc := range []struct {
		name            string
		primary, backup bool
		want            string
	}{
		{"primary", true, false, "ser7"},
		{"backup", false, true, "n239"},
		{"both_prefer_primary", true, true, "ser7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newFBEnv(t)
			fleet := &queueFleet{nodes: make(map[string]queueFleetNode)}
			var probes atomic.Int32
			for _, target := range []queueSource{*cronFallbackReq(retryKey).Executor, cronFallbackReq(retryKey).FallbackExecutors[0]} {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != "GET" || r.URL.Path != "/x/sessions" {
						t.Errorf("unexpected probe %s %s", r.Method, r.URL.Path)
					}
					probes.Add(1)
					if (target.Instance == "ser7" && !tc.primary) || (target.Instance == "n239" && !tc.backup) {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					json.NewEncoder(w).Encode([]queueSession{{Project: target.Project, SessionKey: target.SessionKey, State: "idle"}})
				}))
				t.Cleanup(server.Close)
				fleet.peers = append(fleet.peers, &queueRemote{name: target.Instance, url: server.URL, client: server.Client()})
				fleet.nodes[target.Instance] = queueFleetNode{Instance: target.Instance, unreachableSince: &e.clock}
			}
			e.c.probeCron = fleet.probeCron
			e.c.views = func() map[string]queueView {
				views := make(map[string]queueView)
				for _, node := range fleet.snapshot() {
					views[node.Instance] = node.view()
				}
				return views
			}
			id := enqueueOfflineCron(t, e)
			e.advance(2999 * time.Millisecond)
			e.c.step(t.Context())
			if probes.Load() != 0 || len(e.sentInstances()) != 0 {
				t.Fatal("retried before backoff")
			}
			e.advance(time.Millisecond)
			e.c.step(t.Context())
			e.c.step(t.Context())
			dup, code, err := e.c.enqueue(cronFallbackReq(retryKey))
			e.c.step(t.Context())
			if err != nil || code != http.StatusOK || dup.ID != id || probes.Load() != 2 || len(e.c.items) != 1 {
				t.Fatalf("dup=%+v (%d,%v) probes=%d items=%d", dup, code, err, probes.Load(), len(e.c.items))
			}
			it := e.c.lookup(id)
			if got := e.sentInstances(); len(got) != 1 || got[0] != tc.want || it.StartedAt == nil || it.CronRetry != nil {
				t.Fatalf("dispatch=%v item=%+v", got, it)
			}
			if (tc.want == "ser7" && len(e.notes) != 0) || (tc.want == "n239" && (len(e.notes) != 1 || !strings.Contains(it.FallbackAlert, "定时任务降级"))) {
				t.Fatalf("alerts=%v", e.notes)
			}
			e.finish(id, queueReportDone, "", "ok")
			if e.c.lookup(id).Status != queueStatusDone {
				t.Fatal("recovered cron did not finish")
			}
		})
	}
}

func TestCronRetryExhaustionAndIdempotency(t *testing.T) {
	e := offlineCron(t)
	calls := 0
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { calls++; return e.c.views() }
	id := enqueueOfflineCron(t, e)
	for i, delay := range []time.Duration{3, 6, 12, 20} {
		e.advance(delay * time.Second)
		e.c.step(t.Context())
		e.c.step(t.Context())
		if calls != i+1 || (i < 3 && len(e.notes) > 0) {
			t.Fatalf("round=%d calls=%d alerts=%v", i+1, calls, e.notes)
		}
	}
	it := e.c.lookup(id)
	if it.Executor != nil || it.CronRetry != nil || it.Status != queueStatusQueued || len(it.FallbackHistory) != 2 ||
		it.PrimaryExecutor == nil || it.PrimaryExecutor.Instance != "ser7" || len(it.fallbackCandidates()) != 2 ||
		!strings.Contains(it.LastError, "probes=4 elapsed=41s") || !strings.Contains(it.FallbackAlert, "定时任务全链路失败") {
		t.Fatalf("missing terminal evidence: %+v", it)
	}
	attempts := 0
	for _, h := range it.History {
		if strings.Contains(h.Note, "cron probe #") && strings.Contains(h.Note, "ser7/ser7-claude-ourzhishi=offline") && strings.Contains(h.Note, "n239/vps-haiku=offline") {
			attempts++
		}
	}
	dup, code, err := e.c.enqueue(cronFallbackReq(retryKey))
	if attempts != 4 || len(e.notes) != 1 || len(e.sentInstances()) != 0 || code != http.StatusOK || err != nil || dup.ID != id || dup.Error != it.LastError {
		t.Fatalf("attempts=%d alerts=%v dup=%+v HTTP %d err=%v", attempts, e.notes, dup, code, err)
	}
}

func TestCronRetryQueuedLossAndRestart(t *testing.T) {
	e := newFBEnv(t)
	res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil {
		t.Fatal(err)
	}
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	e.c.step(t.Context())
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { return e.c.views() }
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	reloaded, err := newQueueCenter(e.c.dir)
	if err != nil {
		t.Fatal(err)
	}
	reloaded.now, reloaded.halt, reloaded.spawn, reloaded.views, reloaded.startTurn = e.c.now, e.c.halt, e.c.spawn, e.c.views, e.c.startTurn
	reloaded.probeCron = func(context.Context, []queueSource) map[string]queueView {
		e.setReachable("ser7", true)
		return reloaded.views()
	}
	reloaded.step(t.Context())
	it := reloaded.lookup(res.ID)
	if !it.waitingForProbe() || it.CronRetry.Attempts != 1 {
		t.Fatalf("lost pending retry on restart: %+v", it)
	}
	e.advance(6 * time.Second)
	reloaded.step(t.Context())
	reloaded.step(t.Context())
	if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
		t.Fatalf("restart dispatch=%v", got)
	}
}

func TestCronRetryGuards(t *testing.T) {
	t.Run("quota_with_backup_offline", func(t *testing.T) {
		e := newFBEnv(t)
		res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
		if err != nil {
			t.Fatal(err)
		}
		e.c.step(t.Context())
		e.setReachable("ser7", false)
		e.setReachable("n239", false)
		e.finish(res.ID, queueReportFailed, "quota_exceeded", "429 Individual quota reached")
		it := e.c.lookup(res.ID)
		if it.Executor != nil || it.CronRetry != nil || !strings.Contains(it.LastError, "quota_exceeded") {
			t.Fatalf("retried quota: %+v", it)
		}
	})
	t.Run("halt", func(t *testing.T) {
		e := offlineCron(t)
		e.halted[cronFallbackReq(retryKey).Executor.SessionKey] = true
		if _, code, err := e.c.enqueue(cronFallbackReq(retryKey)); code != http.StatusLocked || err == nil || len(e.c.items) > 0 {
			t.Fatalf("halted: HTTP %d err=%v", code, err)
		}
	})
	t.Run("halt_during_probe", func(t *testing.T) {
		e := offlineCron(t)
		id := enqueueOfflineCron(t, e)
		e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
			e.halted[cronFallbackReq(retryKey).Executor.SessionKey] = true
			e.setReachable("n239", true)
			return e.c.views()
		}
		e.advance(3 * time.Second)
		e.c.step(t.Context())
		it := e.c.lookup(id)
		if it.Executor != nil || it.CronRetry != nil || !strings.Contains(it.LastError, "stopped") || len(e.sentInstances()) != 0 ||
			it.PrimaryExecutor == nil || len(e.notes) != 0 || len(e.alerts) != 0 {
			t.Fatalf("halt ignored: %+v", it)
		}
	})
	t.Run("unknown_target", func(t *testing.T) {
		e := offlineCron(t)
		delete(e.nodes, "n239")
		res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
		if err != nil || res.Error == "" || e.c.lookup(res.ID).CronRetry != nil {
			t.Fatalf("unknown: %+v err=%v", res, err)
		}
	})
	t.Run("non_cron", func(t *testing.T) {
		e := offlineCron(t)
		res, _, err := e.c.enqueue(cronFallbackReq("order:one"))
		if err != nil || res.Error == "" || e.c.lookup(res.ID).CronRetry != nil {
			t.Fatalf("order: %+v err=%v", res, err)
		}
	})
}

func TestCronRetryConcurrentEnqueueAndCancellation(t *testing.T) {
	for _, mode := range []string{"cancel_item", "stop_center", "recover"} {
		t.Run(mode, func(t *testing.T) {
			e := offlineCron(t)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			e.c.spawn = func(f func()) { go f() }
			entered := make(chan struct{}, 8)
			release := make(chan struct{})
			var probes atomic.Int32
			e.c.probeCron = func(probeCtx context.Context, targets []queueSource) map[string]queueView {
				probes.Add(1)
				entered <- struct{}{}
				select {
				case <-probeCtx.Done():
				case <-release:
				}
				// Even a late, successful response cannot override cancellation.
				e.setReachable("ser7", true)
				return e.c.views()
			}
			const n = 24
			var wg sync.WaitGroup
			var created atomic.Int32
			ids := make(chan string, n)
			for range n {
				wg.Go(func() {
					res, code, err := e.c.enqueue(cronFallbackReq(retryKey))
					if err != nil || res.Error != "" || (code != http.StatusCreated && code != http.StatusOK) {
						t.Errorf("enqueue: res=%+v code=%d err=%v", res, code, err)
					}
					if code == http.StatusCreated {
						created.Add(1)
					}
					ids <- res.ID
				})
			}
			wg.Wait()
			close(ids)
			id := <-ids
			for other := range ids {
				if other != id {
					t.Fatalf("two IDs %s %s", id, other)
				}
			}
			if created.Load() != 1 || len(e.c.items) != 1 {
				t.Fatalf("created=%d items=%d", created.Load(), len(e.c.items))
			}
			e.advance(3 * time.Second)
			for range n {
				wg.Go(func() { e.c.step(ctx) })
			}
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("probe did not start")
			}
			wg.Wait()
			// Both the scheduler and duplicate requests must make progress
			// while the worker is blocked in network I/O.
			dup, code, err := e.c.enqueue(cronFallbackReq(retryKey))
			if err != nil || code != http.StatusOK || dup.ID != id {
				t.Fatalf("in flight: %d %+v %v", code, dup, err)
			}
			switch mode {
			case "cancel_item":
				if _, _, err := e.c.cancel(id, "cancel test"); err != nil {
					t.Fatal(err)
				}
			case "stop_center":
				stop()
			case "recover":
				covered, code, err := e.c.enqueue(cronFallbackReq("cron:daily-bug-scan:20261215T0311"))
				if err != nil || code != http.StatusOK || covered.ID != id {
					t.Fatalf("covered minute: %d %+v %v", code, covered, err)
				}
				close(release)
			}
			done := make(chan struct{})
			go func() { e.c.cronWG.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("probe did not exit")
			}
			if probes.Load() != 1 || len(e.c.cronProbes) != 0 {
				t.Fatalf("probes=%d pending=%d", probes.Load(), len(e.c.cronProbes))
			}
			it := e.c.lookup(id)
			if mode == "recover" {
				if it.CronCoveredThrough == "" || it.waitingForProbe() {
					t.Fatalf("lost edit: %+v", it)
				}
				e.c.spawn = func(f func()) { f() }
				for range n {
					wg.Go(func() { e.c.step(ctx) })
				}
				wg.Wait()
				if got := e.sentInstances(); len(got) != 1 || got[0] != "ser7" {
					t.Fatalf("double dispatch: %v", got)
				}
			} else if len(e.sentInstances()) != 0 || (mode == "cancel_item" && (it.Status != queueStatusCancelled || it.CronRetry != nil)) ||
				(mode == "stop_center" && (!it.waitingForProbe() || it.CronRetry.Attempts != 0)) {
				t.Fatalf("late result changed cancelled work: %+v", it)
			}
		})
	}
}

func TestCronRetryConfigurationAndDeadline(t *testing.T) {
	for _, tc := range [][2]string{{"0s", ""}, {"1s,-2s", ""}, {"x", ""}, {"1s", "1s"}, {"1s", "0s"}, {"1s", "6m"}, {"1s,1s,1s,1s,1s,1s,1s,1s,1s", ""}} {
		if _, err := parseCronRetry(tc[0], tc[1]); err == nil {
			t.Fatalf("invalid policy accepted: %v", tc)
		}
	}
	p, err := parseCronRetry("off", "")
	if err != nil || len(p.backoff) != 0 {
		t.Fatalf("off: %+v, %v", p, err)
	}
	e := offlineCron(t)
	e.c.cronRetry, err = parseCronRetry("1s,10s", "5s")
	if err != nil {
		t.Fatal(err)
	}
	id := enqueueOfflineCron(t, e)
	calls := 0
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { calls++; return e.c.views() }
	e.advance(time.Second)
	e.c.step(t.Context())
	e.advance(4 * time.Second)
	e.c.step(t.Context())
	if it := e.c.lookup(id); calls != 1 || it.Executor != nil || !strings.Contains(it.LastError, "probes=1 elapsed=5s") {
		t.Fatalf("deadline: calls=%d item=%+v", calls, it)
	}
}

func TestCronRetrySlowPeerDoesNotDiscardHealthyProbe(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("[]"))
	}))
	defer healthy.Close()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer slow.Close()
	fleet := queueFleet{nodes: make(map[string]queueFleetNode), peers: []*queueRemote{
		{name: "fast", url: healthy.URL, client: healthy.Client()},
		{name: "slow", url: slow.URL, client: slow.Client()},
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	views := fleet.probeCron(ctx, []queueSource{{Instance: "fast"}, {Instance: "slow"}})
	if !views["fast"].Reachable || views["slow"].Reachable || !fleet.snapshot()[0].Reachable {
		t.Fatal("healthy peer was not published to dispatch after sibling timed out")
	}
}

func TestCronRetryOlderPollCannotUndoRecovery(t *testing.T) {
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("[]"))
	}))
	defer s.Close()
	fleet := queueFleet{nodes: make(map[string]queueFleetNode), peers: []*queueRemote{{name: "peer", url: s.URL, client: s.Client()}}}
	var wg sync.WaitGroup
	wg.Go(func() { fleet.poll(t.Context()) })
	<-started
	fleet.probeCron(t.Context(), []queueSource{{Instance: "peer"}})
	close(release)
	wg.Wait()
	if !fleet.snapshot()[0].Reachable {
		t.Fatal("stale poll clobbered fresh view")
	}
}

func TestCronRetryNeverReplaysFailedTurn(t *testing.T) {
	e := newFBEnv(t)
	res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil {
		t.Fatal(err)
	}
	e.c.step(t.Context())
	e.finish(res.ID, queueReportFailed, queueReasonExecutorUnavail, "executor unreachable")
	if it := e.c.lookup(res.ID); it.Instance != "n239" || it.Status != queueStatusQueued {
		t.Fatalf("expected switched backup: %+v", it)
	}
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	e.c.step(t.Context())
	if it := e.c.lookup(res.ID); it.CronRetry != nil || it.Executor != nil {
		t.Fatalf("replayed a started turn: %+v", it)
	}
}

func TestCronRetryProbeRejectsDeterministicHTTP(t *testing.T) {
	e := offlineCron(t)
	id := enqueueOfflineCron(t, e)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer s.Close()
	fleet := queueFleet{nodes: make(map[string]queueFleetNode), peers: []*queueRemote{
		{name: "ser7", url: s.URL, client: s.Client()},
		{name: "n239", url: s.URL, client: s.Client()},
	}}
	e.c.probeCron = fleet.probeCron
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	if it := e.c.lookup(id); it.CronRetry != nil || it.Executor != nil || !strings.Contains(it.LastError, "probes=1") {
		t.Fatalf("retried HTTP 429: %+v", it)
	}
}

func TestCronRetryHTTPAckAndCenterShutdown(t *testing.T) {
	e := offlineCron(t)
	mux := http.NewServeMux()
	e.c.register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	remote := queueRemote{url: server.URL, client: server.Client()}
	req := cronFallbackReq(retryKey)
	requestCtx, endRequest := context.WithCancel(t.Context())
	res, code, err := remote.enqueueCron(requestCtx, req)
	endRequest()
	if err != nil || code != http.StatusCreated || res.Error != "" || !e.c.lookup(res.ID).waitingForProbe() {
		t.Fatalf("expected durable HTTP acceptance, got %+v HTTP %d err=%v", res, code, err)
	}

	entered := make(chan struct{})
	exited := make(chan struct{})
	e.c.probeCron = func(ctx context.Context, _ []queueSource) map[string]queueView {
		close(entered)
		<-ctx.Done()
		close(exited)
		return e.c.views()
	}
	e.c.spawn = func(f func()) { go f() }
	e.advance(3 * time.Second)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { e.c.run(ctx); close(done) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request cancellation lost the accepted job")
	}
	dupCtx, stop := context.WithTimeout(t.Context(), time.Second)
	dup, code, err := remote.enqueueCron(dupCtx, req)
	stop()
	if err != nil || code != http.StatusOK || dup.ID != res.ID {
		t.Fatalf("HTTP enqueue blocked behind probe: %+v HTTP %d err=%v", dup, code, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("center did not shut down")
	}
	select {
	case <-exited:
	default:
		t.Fatal("center returned before its probe exited")
	}
	if it := e.c.lookup(res.ID); !it.waitingForProbe() || it.CronRetry.Attempts != 0 || len(e.sentInstances()) != 0 || len(e.notes) > 0 {
		t.Fatalf("shutdown lost retry: %+v", it)
	}
}

func TestCronRetryRemoteHaltIsSilent(t *testing.T) {
	e := newFBEnv(t)
	res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
	if err != nil {
		t.Fatal(err)
	}
	e.setReachable("ser7", false)
	e.setReachable("n239", false)
	e.c.step(t.Context())
	if it := e.c.lookup(res.ID); !it.waitingForProbe() || it.PrimaryExecutor == nil {
		t.Fatalf("queued loss did not schedule probe: %+v", it)
	}
	e.setReachable("ser7", true)
	views := e.c.views()
	views["ser7"].Sessions[0].Halted = true
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView { return views }
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	it := e.c.lookup(res.ID)
	if it.Executor != nil || it.CronRetry != nil || it.PrimaryExecutor == nil ||
		!strings.Contains(it.FallbackAlert, "stopped") || it.LastError != it.FallbackAlert ||
		len(e.notes) != 0 || len(e.alerts) != 0 || len(e.sentInstances()) != 0 {
		t.Errorf("halted session must abort silently: error=%q notes=%v alerts=%v", it.LastError, e.notes, e.alerts)
	}
	e.c.mu.Lock()
	targets := e.c.reachableAlertTargetsLocked(it, views)
	e.c.mu.Unlock()
	if len(targets) != 0 {
		t.Errorf("halted target eligible for notifications: %v", targets)
	}
}

func TestCronRetryHaltCheckFailureIsFinal(t *testing.T) {
	e := offlineCron(t)
	id := enqueueOfflineCron(t, e)
	e.advance(3 * time.Second)
	// Claim directly so unrelated lane checks in step cannot consume the error.
	e.c.mu.Lock()
	probe := e.c.claimCronProbeLocked(t.Context(), e.c.items[id], e.c.now())
	e.c.mu.Unlock()
	if probe == nil {
		t.Fatal("missing claim")
	}
	checks := 0
	e.c.halt = func(string) (bool, error) {
		checks++
		if checks == 1 {
			return false, errors.New("temporary stop marker error")
		}
		return false, nil
	}
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
		t.Fatal("unsafe to probe after a halt check error")
		return nil
	}
	probe()
	it := e.c.lookup(id)
	if checks != 1 || it.Executor != nil || it.PrimaryExecutor == nil || it.CronRetry != nil ||
		!strings.Contains(it.LastError, "cannot check group stop marker") || it.FallbackAlert != it.LastError ||
		strings.Contains(it.LastError, "probes=0") || len(e.notes) != 0 || len(e.alerts) != 0 {
		t.Fatalf("halt check was reinterpreted as exhaustion: checks=%d error=%q notes=%v alerts=%v", checks, it.LastError, e.notes, e.alerts)
	}
}

func TestCronRetryReceiptIsolation(t *testing.T) {
	for _, action := range []string{"done", "superseded"} {
		t.Run(action, func(t *testing.T) {
			e := offlineCron(t)
			id := enqueueOfflineCron(t, e)
			e.setReachable("ser7", true)
			req := cronFallbackReq("ordinary-order")
			req.FallbackExecutors = nil
			req.Prompt = "unrelated work"
			res, _, err := e.c.enqueue(req)
			if err != nil {
				t.Fatal(err)
			}
			e.c.step(t.Context())
			active := e.c.lookup(res.ID)
			pending := e.c.lookup(id)
			if active.StartedAt == nil || !pending.waitingForProbe() {
				t.Fatal("expected active order alongside waiting cron")
			}
			if len(active.DispatchQueue) != 0 || strings.Contains(active.DispatchBody, id) {
				t.Errorf("waiting cron leaked into ordinary dispatch: %+v", active.DispatchQueue)
			}
			outcome := queueTurnAction{ID: id, Action: action, Reason: "claimed by sibling"}
			if action == "superseded" {
				outcome.By = active.ID
			}
			receipt := queueTurnReceipt{Items: []queueTurnAction{outcome}}
			// Even an old dispatcher offering this exact revision must be
			// rejected by the receipt validator, independent of filtering.
			legacy := active.clone()
			legacy.DispatchQueue = []queueBrief{{ID: id, Revision: pending.Revision}}
			e.c.mu.Lock()
			_, err = e.c.applyQueueReceiptLocked(legacy, legacy.clone(), receipt)
			e.c.mu.Unlock()
			if err == nil || !strings.Contains(err.Error(), "unavailable") {
				t.Errorf("accepted legacy receipt: %v", err)
			}
			_, err = e.c.report(active.ID, "finished", queueTurnReport{TurnID: active.TurnID, Attempt: active.Attempt, Status: queueReportDone, Tail: "ordinary order finished", QueueReceipt: &receipt})
			if err != nil {
				t.Fatal(err)
			}
			finished := e.c.lookup(res.ID)
			after := e.c.lookup(id)
			if finished.Status != queueStatusDone || !strings.Contains(finished.History[len(finished.History)-1].Note, "queue receipt rejected") ||
				!after.waitingForProbe() || after.Revision != pending.Revision || after.Status != queueStatusQueued || after.SupersededBy != "" {
				t.Fatalf("receipt affected cron: status=%s revision=%d superseded=%q", after.Status, after.Revision, after.SupersededBy)
			}
		})
	}
}

func TestCronRetryBackoffAfterSlowProbe(t *testing.T) {
	e := offlineCron(t)
	id := enqueueOfflineCron(t, e)
	calls := 0
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
		calls++
		e.advance(5 * time.Second)
		return e.c.views()
	}
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	it := e.c.lookup(id)
	if !it.waitingForProbe() || it.CronRetry.NextAt.Sub(e.clock) != 6*time.Second {
		t.Fatalf("probe time consumed the next delay: now=%s state=%+v", e.clock, it.CronRetry)
	}
	e.advance(6*time.Second - time.Millisecond)
	e.c.step(t.Context())
	if calls != 1 {
		t.Fatal("second probe fired early")
	}
	e.advance(time.Millisecond)
	e.c.step(t.Context())
	if calls != 2 {
		t.Fatal("second probe not scheduled")
	}
}

func TestCronRetrySlowPeerKeepsFastRejection(t *testing.T) {
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	defer fast.Close()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer slow.Close()
	fleet := queueFleet{nodes: map[string]queueFleetNode{
		"fast": {Instance: "fast", Reachable: true, Sessions: []queueSession{{State: "idle"}}},
		"slow": {Instance: "slow", Reachable: true},
	}, peers: []*queueRemote{
		{name: "fast", url: fast.URL, client: fast.Client()},
		{name: "slow", url: slow.URL, client: slow.Client()},
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	results := fleet.probeCron(ctx, []queueSource{{Instance: "fast"}, {Instance: "slow"}})
	nodes := fleet.snapshot()
	if ctx.Err() != context.DeadlineExceeded || !results["fast"].probeRejected || nodes[0].Reachable || !nodes[0].probeRejected ||
		len(nodes[0].Sessions) != 0 || nodes[0].unreachableSince == nil || !nodes[1].Reachable {
		t.Fatalf("shared deadline corrupted per-peer results: %+v", nodes)
	}
}

func TestCronRetryConfigWhitespaceAndWrappedErrors(t *testing.T) {
	p, err := parseCronRetry(" off ", " 55s ")
	if err != nil || len(p.backoff) != 0 {
		t.Fatalf("off with whitespace: %+v, %v", p, err)
	}
	p, err = parseCronRetry(" 1s, 2s ", " 10s ")
	if err != nil || len(p.backoff) != 2 || p.window != 10*time.Second {
		t.Fatalf("trimmed policy: %+v, %v", p, err)
	}
	for _, tc := range [][2]string{{"bad", ""}, {"", "bad"}} {
		_, err := parseCronRetry(tc[0], tc[1])
		if errors.Unwrap(err) == nil {
			t.Errorf("lost duration parse error for %v: %v", tc, err)
		}
	}
}

func TestCronRetryStaleRefreshCopiesSessions(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("[]")) }))
	defer s.Close()
	fleet := queueFleet{nodes: map[string]queueFleetNode{
		"peer": {Instance: "peer", Reachable: true, requestedAt: time.Now().Add(time.Hour), Sessions: []queueSession{{State: "idle"}}},
	}, peers: []*queueRemote{{name: "peer", url: s.URL, client: s.Client()}}}
	result := fleet.refresh(t.Context(), fleet.peers)
	result[0].Sessions[0].State = "busy"
	if fleet.snapshot()[0].Sessions[0].State != "idle" {
		t.Fatal("stale refresh returned a mutable alias into the fleet cache")
	}
}

func TestCronRetryAPIServerStopWaitsForProbe(t *testing.T) {
	var calls atomic.Int32
	inFlight, cancelled := make(chan struct{}), make(chan struct{})
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n <= 2 {
			// First periodic poll marks both peers offline.
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if n == 3 {
			close(inFlight)
		}
		<-r.Context().Done()
		if n == 3 {
			close(cancelled)
		}
	}))
	defer peer.Close()
	s := &APIServer{}
	s.Stop() // queue disabled
	cfg := QueueCenterConfig{Instance: "center", Address: "127.0.0.1:0", CronRetryBackoff: "20ms,50ms", CronRetryWindow: "10s",
		Peers: []QueuePeerConfig{{Name: "ser7", URL: peer.URL}, {Name: "n239", URL: peer.URL}}}
	if err := s.StartQueueCenter(cfg, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer s.Stop() // repeat after explicit shutdown
	c := s.queueCenter
	req := cronFallbackReq(retryKey)
	deadline := time.Now().Add(3 * time.Second)
	for !allCronTargetsOffline([]queueSource{*req.Executor, req.FallbackExecutors[0]}, c.views()) {
		if time.Now().After(deadline) {
			t.Fatal("initial fleet poll did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	res, _, err := c.enqueue(req)
	if err != nil {
		t.Fatal(err)
	}
	it := c.lookup(res.ID)
	if !it.waitingForProbe() || it.CronRetry.Deadline.Sub(it.CronRetry.StartedAt) != 10*time.Second ||
		it.CronRetry.NextAt.Sub(it.CronRetry.StartedAt) != 20*time.Millisecond {
		t.Fatalf("configuration not applied: %+v", it.CronRetry)
	}
	// Wake the real scheduler at the configured due time, ahead of the
	// periodic poll. Do not replace the probe, transport or shutdown hook.
	time.Sleep(time.Until(it.CronRetry.NextAt))
	c.signal()
	select {
	case <-inFlight:
	case <-time.After(3 * time.Second):
		t.Fatal("probe never reached peer")
	}
	// Hold the worker at its final lock acquisition after HTTP cancellation.
	// Waiting just for the socket to close cannot satisfy this assertion.
	c.mu.Lock()
	if c.cronProbes[res.ID] == nil {
		c.mu.Unlock()
		t.Fatal("expected an in-flight retry")
	}
	stopped := make(chan struct{})
	go func() { s.Stop(); close(stopped) }()
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		c.mu.Unlock()
		t.Fatal("Stop did not cancel HTTP probe")
	}
	select {
	case <-stopped:
		c.mu.Unlock()
		t.Fatal("Stop returned before probe cleanup")
	case <-time.After(50 * time.Millisecond):
	}
	c.mu.Unlock()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not join the center")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.cronProbes) != 0 || c.items[res.ID].Revision != it.Revision {
		t.Fatal("unfinished probe or state mutation on shutdown")
	}
}

func attachReloadedCallbacks(dst, src *queueCenter) {
	dst.now, dst.halt, dst.spawn, dst.views, dst.startTurn, dst.notify, dst.notifyFallback =
		src.now, src.halt, src.spawn, src.views, src.startTurn, src.notify, src.notifyFallback
}

func reloadWithLegacyCronRetry(t *testing.T, e *fbEnv, itemID string, legacy map[string]any) *queueCenter {
	t.Helper()
	it := e.c.lookup(itemID)
	if it == nil {
		t.Fatalf("item %s not found", itemID)
	}
	rawItem, err := json.Marshal(it)
	if err != nil {
		t.Fatal(err)
	}
	var itemMap map[string]any
	if err := json.Unmarshal(rawItem, &itemMap); err != nil {
		t.Fatal(err)
	}
	itemMap["revision"] = it.Revision + 1
	itemMap["cron_retry"] = legacy
	event := map[string]any{
		"at":      e.clock,
		"note":    "legacy cron_retry fixture",
		"changes": []any{itemMap},
	}
	line, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(e.c.eventsPath(), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	rawPatched, err := json.Marshal(itemMap)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(e.c.itemPath(itemID), rawPatched, 0600); err != nil {
		t.Fatal(err)
	}
	reloaded, err := newQueueCenter(e.c.dir)
	if err != nil {
		t.Fatal(err)
	}
	attachReloadedCallbacks(reloaded, e.c)
	return reloaded
}

func hasHistoryNote(it *queueItem, substr string) bool {
	for _, h := range it.History {
		if strings.Contains(h.Note, substr) {
			return true
		}
	}
	return false
}

func TestCronRetryPausedWindowSurvivesHealthyLaneWait(t *testing.T) {
	e := offlineCron(t)
	var probes int
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
		probes++
		if probes == 2 {
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
		} else if probes == 3 {
			e.setReachable("n239", true)
			e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
		}
		return e.c.views()
	}
	id := enqueueOfflineCron(t, e)
	// Episode 1: probe #1 (+3s) offline, probe #2 (+6s, 9s offline total) recovers n239 busy.
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	e.advance(6 * time.Second)
	e.c.step(t.Context())

	it := e.c.lookup(id)
	if it.waitingForProbe() || it.CronRetry == nil || !it.CronRetry.Deadline.IsZero() ||
		!it.CronRetry.EpisodeStartedAt.IsZero() || it.CronRetry.EpisodeAttempts != 0 ||
		it.CronRetry.OfflineSpent != 9*time.Second || it.CronRetry.Attempts != 2 ||
		it.Instance != "n239" || len(e.notes) != 1 || !strings.Contains(it.FallbackAlert, "定时任务降级") {
		t.Fatalf("unexpected paused state after probe #2: item=%+v retry=%+v notes=%v", it, it.CronRetry, e.notes)
	}
	firstAlert := it.FallbackAlert

	// Healthy lane executes predecessor for 2m10s (> 55s window).
	e.advance(2*time.Minute + 10*time.Second)
	e.c.step(t.Context())
	if cur := e.c.lookup(id); cur.Status != queueStatusQueued || cur.StartedAt != nil || len(e.sentInstances()) != 0 {
		t.Fatalf("should remain queued behind busy predecessor: %+v", cur)
	}

	// Predecessor finishes, transient flap drops n239 right before dispatch.
	e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
	e.setReachable("n239", false)
	e.c.step(t.Context())
	it = e.c.lookup(id)
	if !it.waitingForProbe() || it.CronRetry.Attempts != 2 || it.CronRetry.EpisodeAttempts != 0 ||
		it.CronRetry.OfflineSpent != 9*time.Second || it.CronRetry.NextAt.Sub(e.clock) != 3*time.Second ||
		it.CronRetry.Deadline.Sub(e.clock) != 46*time.Second {
		t.Fatalf("second episode did not resume remaining budget with backoff[0]: now=%s retry=%+v err=%q", e.clock, it.CronRetry, it.LastError)
	}

	// Probe #3 recovers n239 after 3s (cumulative offline 12s).
	e.advance(3 * time.Second)
	e.c.step(t.Context())
	it = e.c.lookup(id)
	if probes != 3 || it.waitingForProbe() || it.CronRetry == nil || it.CronRetry.OfflineSpent != 12*time.Second ||
		len(e.notes) != 1 || it.FallbackAlert != firstAlert || !hasHistoryNote(it, "cron probe #3 elapsed=12s") {
		t.Fatalf("unexpected recovery on probe #3: probes=%d notes=%v retry=%+v alert=%q history=%+v", probes, e.notes, it.CronRetry, it.FallbackAlert, it.History)
	}

	e.c.step(t.Context())
	it = e.c.lookup(id)
	if got := e.sentInstances(); len(got) != 1 || got[0] != "n239" || it.StartedAt == nil || it.CronRetry != nil {
		t.Fatalf("failed to dispatch after probe #3 recovery: sent=%v item=%+v", got, it)
	}
	e.finish(id, queueReportDone, "", "ok")
	if e.c.lookup(id).Status != queueStatusDone {
		t.Fatal("recovered cron did not finish")
	}
}

func TestCronRetrySecondEpisodeAfterFullFirstBackoff(t *testing.T) {
	e := offlineCron(t)
	var probes int
	e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
		probes++
		if probes == 4 {
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
		} else if probes == 5 {
			e.setReachable("n239", true)
			e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
		}
		return e.c.views()
	}
	id := enqueueOfflineCron(t, e)
	for _, d := range []time.Duration{3, 6, 12, 20} {
		e.advance(d * time.Second)
		e.c.step(t.Context())
	}
	it := e.c.lookup(id)
	if probes != 4 || it.waitingForProbe() || it.CronRetry.Attempts != 4 || it.CronRetry.OfflineSpent != 41*time.Second || len(e.notes) != 1 {
		t.Fatalf("unexpected state after 4th probe recovery: probes=%d retry=%+v notes=%v", probes, it.CronRetry, e.notes)
	}

	e.advance(2 * time.Minute)
	e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
	e.setReachable("n239", false)
	e.c.step(t.Context())
	it = e.c.lookup(id)
	if !it.waitingForProbe() || it.CronRetry.Deadline.Sub(e.clock) != 14*time.Second || it.CronRetry.NextAt.Sub(e.clock) != 3*time.Second {
		t.Fatalf("expected 14s remaining window after full first backoff: now=%s retry=%+v", e.clock, it.CronRetry)
	}

	e.advance(3 * time.Second)
	e.c.step(t.Context())
	e.c.step(t.Context())
	it = e.c.lookup(id)
	if probes != 5 || len(e.sentInstances()) != 1 || e.sentInstances()[0] != "n239" || it.StartedAt == nil ||
		len(e.notes) != 1 || !hasHistoryNote(it, "cron probe #5 elapsed=44s") {
		t.Fatalf("probe #5 did not recover and dispatch: probes=%d sent=%v notes=%v item=%+v", probes, e.sentInstances(), e.notes, it)
	}
}

func TestCronRetryExhaustedWhenRemainingAtMostFirstBackoff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		spent    time.Duration
		wantNote string
	}{
		{"equal_first_backoff", 52 * time.Second, "offline_spent=52s remaining=3s"},
		{"below_first_backoff", 53 * time.Second, "offline_spent=53s remaining=2s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := offlineCron(t)
			var probes int
			e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
				probes++
				// First delay is 3s; spend the remainder inside the probe.
				e.advance(tc.spent - 3*time.Second)
				e.setReachable("n239", true)
				e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
				return e.c.views()
			}
			id := enqueueOfflineCron(t, e)
			e.advance(3 * time.Second)
			e.c.step(t.Context())
			if it := e.c.lookup(id); it.waitingForProbe() || it.CronRetry.OfflineSpent != tc.spent {
				t.Fatalf("setup failed: retry=%+v", it.CronRetry)
			}

			e.advance(2 * time.Minute)
			e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
			e.setReachable("n239", false)
			e.c.step(t.Context())
			it := e.c.lookup(id)
			if probes != 1 || it.Executor != nil || it.CronRetry != nil || !strings.Contains(it.LastError, "定时任务全链路失败") ||
				!hasHistoryNote(it, "cron retry budget exhausted") || !hasHistoryNote(it, tc.wantNote) {
				t.Fatalf("expected immediate exhaustion without 0-probe wait: probes=%d item=%+v history=%+v", probes, it, it.History)
			}
		})
	}
}

func TestCronRetryFlappingHitsHardCaps(t *testing.T) {
	t.Run("attempt_cap", func(t *testing.T) {
		e := offlineCron(t)
		var probes int
		e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
			probes++
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
			return e.c.views()
		}
		id := enqueueOfflineCron(t, e)
		// 8 episodes x 3s = 24s (< 52s), must stop at 2*len(backoff)=8.
		for ep := range 9 {
			e.advance(3 * time.Second)
			e.c.step(t.Context())
			if ep < 8 {
				if it := e.c.lookup(id); it.CronRetry == nil || it.CronRetry.Attempts != ep+1 {
					t.Fatalf("episode %d unexpected retry state: %+v", ep+1, it.CronRetry)
				}
				e.advance(30 * time.Second)
				e.setReachable("n239", false)
				e.c.step(t.Context())
			}
		}
		it := e.c.lookup(id)
		if probes != 8 || it.Executor != nil || it.CronRetry != nil ||
			!hasHistoryNote(it, "attempts=8/8") || !hasHistoryNote(it, "offline_spent=24s") || len(e.notes) != 2 {
			t.Fatalf("attempt cap failed: probes=%d notes=%v item=%+v history=%+v", probes, e.notes, it, it.History)
		}
	})

	t.Run("window_cap", func(t *testing.T) {
		e := offlineCron(t)
		var probes int
		e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
			probes++
			if probes <= 5 {
				// 5 episodes x 10s = 50s offline (remaining 5s > 3s).
				e.advance(7 * time.Second)
			}
			// Episode 6 probe #1 takes 3s -> total 53s (remaining 2s <= 3s).
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
			return e.c.views()
		}
		id := enqueueOfflineCron(t, e)
		for ep := range 6 {
			e.advance(3 * time.Second)
			e.c.step(t.Context())
			e.advance(30 * time.Second)
			e.setReachable("n239", false)
			e.c.step(t.Context())
			if ep < 5 && !e.c.lookup(id).waitingForProbe() {
				t.Fatalf("episode %d exhausted too early: %+v", ep+1, e.c.lookup(id).History)
			}
		}
		it := e.c.lookup(id)
		if probes != 6 || it.Executor != nil || it.CronRetry != nil ||
			!hasHistoryNote(it, "attempts=6/8") || !hasHistoryNote(it, "offline_spent=53s remaining=2s") {
			t.Fatalf("window cap failed: probes=%d item=%+v history=%+v", probes, it, it.History)
		}
	})
}

func TestCronRetryRestartAndLegacyCompatibility(t *testing.T) {
	t.Run("paused_restart_preserves_budget", func(t *testing.T) {
		e := offlineCron(t)
		var probes int
		e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
			probes++
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
			return e.c.views()
		}
		id := enqueueOfflineCron(t, e)
		e.advance(3 * time.Second)
		e.c.step(t.Context())

		reloaded := func() *queueCenter {
			c, err := newQueueCenter(e.c.dir)
			if err != nil {
				t.Fatal(err)
			}
			attachReloadedCallbacks(c, e.c)
			c.probeCron = func(context.Context, []queueSource) map[string]queueView {
				probes++
				e.setReachable("n239", true)
				e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
				return e.c.views()
			}
			return c
		}()

		e.advance(2 * time.Minute)
		e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
		e.setReachable("n239", false)
		reloaded.step(t.Context())
		it := reloaded.lookup(id)
		if !it.waitingForProbe() || it.CronRetry.Attempts != 1 || it.CronRetry.OfflineSpent != 3*time.Second ||
			it.CronRetry.Deadline.Sub(e.clock) != 52*time.Second || it.CronRetry.NextAt.Sub(e.clock) != 3*time.Second {
			t.Fatalf("paused state lost across restart: now=%s retry=%+v", e.clock, it.CronRetry)
		}
		e.advance(3 * time.Second)
		reloaded.step(t.Context())
		reloaded.step(t.Context())
		if probes != 2 || len(e.sentInstances()) != 1 || len(e.notes) != 1 || !hasHistoryNote(reloaded.lookup(id), "cron probe #2 elapsed=6s") {
			t.Fatalf("restart resume failed: probes=%d sent=%v notes=%v", probes, e.sentInstances(), e.notes)
		}
	})

	t.Run("legacy_active_json_no_mutation_and_no_race", func(t *testing.T) {
		e := offlineCron(t)
		id := enqueueOfflineCron(t, e)
		t0 := e.clock
		reloaded := reloadWithLegacyCronRetry(t, e, id, map[string]any{
			"started_at": t0,
			"deadline":   t0.Add(55 * time.Second),
			"next_at":    t0.Add(3 * time.Second),
			"attempts":   3,
		})
		reloaded.spawn = func(f func()) { go f() }
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var probes atomic.Int32
		reloaded.probeCron = func(context.Context, []queueSource) map[string]queueView {
			probes.Add(1)
			entered <- struct{}{}
			<-release
			return reloaded.views()
		}

		reloaded.mu.Lock()
		origPtr := reloaded.items[id].CronRetry
		reloaded.mu.Unlock()
		e.advance(3 * time.Second)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { reloaded.step(t.Context()) })
		}
		<-entered
		wg.Wait()
		// Original committed pointer must stay completely unmutated.
		if !origPtr.EpisodeStartedAt.IsZero() || origPtr.EpisodeAttempts != 0 || origPtr.Attempts != 3 {
			t.Fatalf("legacy active state mutated in place: %+v", origPtr)
		}
		close(release)
		reloaded.cronWG.Wait()
		it := reloaded.lookup(id)
		// Legacy attempts=3 normalizes EpisodeAttempts=3, so probe #4 exhausts instead of scheduling #5.
		if probes.Load() != 1 || it.Executor != nil || it.CronRetry != nil || !strings.Contains(it.LastError, "probes=4 elapsed=3s") {
			t.Fatalf("legacy active did not exhaust at attempt 4: probes=%d item=%+v", probes.Load(), it)
		}
	})

	t.Run("legacy_paused_json_converts_offline_spent", func(t *testing.T) {
		e := offlineCron(t)
		id := enqueueOfflineCron(t, e)
		t0 := e.clock
		reloaded := reloadWithLegacyCronRetry(t, e, id, map[string]any{
			"started_at": t0,
			"deadline":   t0.Add(15 * time.Second),
			"next_at":    time.Time{},
			"attempts":   2,
		})
		// At T0+5s, remaining=10s -> OfflineSpent must convert to 55s-10s=45s.
		e.advance(5 * time.Second)
		reloaded.step(t.Context())
		it := reloaded.lookup(id)
		if !it.waitingForProbe() || it.CronRetry.OfflineSpent != 45*time.Second ||
			it.CronRetry.Deadline.Sub(e.clock) != 10*time.Second || it.CronRetry.NextAt.Sub(e.clock) != 3*time.Second {
			t.Fatalf("legacy paused conversion failed: now=%s retry=%+v", e.clock, it.CronRetry)
		}
		reloaded.probeCron = func(context.Context, []queueSource) map[string]queueView {
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
			return e.c.views()
		}
		e.advance(3 * time.Second)
		reloaded.step(t.Context())
		it = reloaded.lookup(id)
		if it.waitingForProbe() || it.CronRetry.OfflineSpent != 48*time.Second || !it.CronRetry.Deadline.IsZero() {
			t.Fatalf("legacy paused inflated budget after recovery: retry=%+v", it.CronRetry)
		}
		e.advance(2 * time.Minute)
		e.setIdle("n239", "vps-haiku", "feishu:oc_bugscan:ou_main")
		e.setReachable("n239", false)
		reloaded.step(t.Context())
		it = reloaded.lookup(id)
		if !it.waitingForProbe() || it.CronRetry.Deadline.Sub(e.clock) != 7*time.Second || it.CronRetry.OfflineSpent != 48*time.Second {
			t.Fatalf("subsequent episode lost converted budget: now=%s retry=%+v", e.clock, it.CronRetry)
		}
	})

	t.Run("clock_rollback_and_negative_offline_spent", func(t *testing.T) {
		e := offlineCron(t)
		id := enqueueOfflineCron(t, e)
		t0 := e.clock
		reloaded := reloadWithLegacyCronRetry(t, e, id, map[string]any{
			"started_at": t0,
			"deadline":   t0.Add(90 * time.Second),
			"next_at":    time.Time{},
			"attempts":   1,
		})
		reloaded.step(t.Context())
		it := reloaded.lookup(id)
		if !it.waitingForProbe() || it.CronRetry.OfflineSpent != 0 || it.CronRetry.Deadline.Sub(e.clock) != 55*time.Second {
			t.Fatalf("clock rollback not clamped to window: retry=%+v", it.CronRetry)
		}

		neg := cronRetryState{
			StartedAt:        t0,
			EpisodeStartedAt: t0.Add(10 * time.Second),
			OfflineSpent:     -10 * time.Second,
		}
		if got := neg.totalOffline(t0); got != 0 {
			t.Fatalf("expected negative OfflineSpent and elapsed clamped to 0, got %s", got)
		}
		e2 := offlineCron(t)
		id2 := enqueueOfflineCron(t, e2)
		it2 := e2.c.lookup(id2)
		it2.CronRetry = &cronRetryState{
			StartedAt:    t0,
			OfflineSpent: -10 * time.Second,
		}
		if !e2.c.deferOfflineCron(it2, e2.c.views()) || it2.CronRetry.OfflineSpent != 0 || it2.CronRetry.Deadline.Sub(e2.clock) != 55*time.Second {
			t.Fatalf("deferOfflineCron did not clamp negative OfflineSpent: %+v", it2.CronRetry)
		}
	})
}

func TestCronRetryZeroReplayAndActiveReentryGuards(t *testing.T) {
	t.Run("failed_turn_after_long_wait_never_retries", func(t *testing.T) {
		e := newFBEnv(t)
		res, _, err := e.c.enqueue(cronFallbackReq(retryKey))
		if err != nil {
			t.Fatal(err)
		}
		e.c.step(t.Context())
		e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
		e.finish(res.ID, queueReportFailed, queueReasonExecutorUnavail, "executor unreachable")
		if it := e.c.lookup(res.ID); it.Instance != "n239" || it.Status != queueStatusQueued {
			t.Fatalf("expected switched backup: %+v", it)
		}
		e.advance(2 * time.Minute)
		e.setReachable("ser7", false)
		e.setReachable("n239", false)
		e.c.step(t.Context())
		if it := e.c.lookup(res.ID); it.CronRetry != nil || it.Executor != nil || len(e.sentInstances()) != 1 {
			t.Fatalf("replayed a started turn after long wait: sent=%v item=%+v", e.sentInstances(), it)
		}
	})

	t.Run("active_state_reentry_returns_false_unchanged", func(t *testing.T) {
		e := offlineCron(t)
		id := enqueueOfflineCron(t, e)
		it := e.c.lookup(id)
		origPtr := it.CronRetry
		origVal := *origPtr
		if e.c.deferOfflineCron(it, e.c.views()) {
			t.Fatal("deferOfflineCron must return false on active state")
		}
		if it.CronRetry != origPtr || *it.CronRetry != origVal {
			t.Fatalf("active state pointer or contents changed: ptrEq=%v got=%+v want=%+v", it.CronRetry == origPtr, *it.CronRetry, origVal)
		}
	})

	t.Run("same_target_recovery_with_empty_alert_emits_alert", func(t *testing.T) {
		e := offlineCron(t)
		var probes int
		e.c.probeCron = func(context.Context, []queueSource) map[string]queueView {
			probes++
			e.setReachable("n239", true)
			e.setBusy("n239", "vps-haiku", "feishu:oc_bugscan:ou_main", "q_prev")
			return e.c.views()
		}
		id := enqueueOfflineCron(t, e)
		e.advance(3 * time.Second)
		e.c.step(t.Context())
		if len(e.notes) != 1 {
			t.Fatalf("expected 1 initial fallback note, got %v", e.notes)
		}
		// Simulate missing FallbackAlert while still targeting backup n239.
		e.c.mu.Lock()
		cur := e.c.items[id].clone()
		cur.FallbackAlert = ""
		if err := e.c.commitLocked("clear alert fixture", cur); err != nil {
			e.c.mu.Unlock()
			t.Fatal(err)
		}
		e.c.mu.Unlock()

		e.advance(2 * time.Minute)
		e.setReachable("n239", false)
		e.c.step(t.Context())
		e.advance(3 * time.Second)
		e.c.step(t.Context())
		it := e.c.lookup(id)
		if probes != 2 || len(e.notes) != 2 || !strings.Contains(it.FallbackAlert, "定时任务降级") {
			t.Fatalf("MOD-3 empty alert guard failed: probes=%d notes=%v alert=%q", probes, e.notes, it.FallbackAlert)
		}
	})
}

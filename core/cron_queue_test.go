package core

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestQueueCronUsesSchedulerSessionMode(t *testing.T) {
	engine, _, _ := qxEnv(t)
	scheduler := NewCronScheduler(nil)
	scheduler.SetDefaultSessionMode("new_per_run")
	engine.SetCronScheduler(scheduler)

	var req queueEnqueueRequest
	engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: func(_ context.Context, next queueEnqueueRequest) (queueEnqueueResponse, int, error) {
		req = next
		return queueEnqueueResponse{ID: "q_patrol"}, http.StatusCreated, nil
	}})
	job := &CronJob{ID: "patrol", Project: "test", SessionKey: "test:chat:commander", Prompt: "patrol", QueueDispatch: true}
	for _, tc := range []struct {
		name, mode string
		want       bool
	}{
		{"inherit new_per_run", "", true},
		{"explicit reuse", "reuse", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job.SessionMode = tc.mode
			if err := engine.ExecuteCronJob(job); err != nil {
				t.Fatal(err)
			}
			if req.Executor == nil || req.NewSession != tc.want {
				t.Fatalf("enqueued NewSession = %v, want %v (executor %+v)", req.NewSession, tc.want, req.Executor)
			}
		})
	}
}

func TestQueueCronSkipsUndispatchablePending(t *testing.T) {
	for _, state := range []string{"retry held", "dependency pending"} {
		t.Run(state, func(t *testing.T) {
			e := newQCEnv(t, t.TempDir())
			prefix := "cron:patrol:"
			pending := e.mustEnqueue(prefix+e.clock.UTC().Format(cronQueueMinute), func(req *queueEnqueueRequest) {
				if state == "dependency pending" {
					wait := e.mustEnqueue("dependency")
					req.WaitsOn = &queueWaits{IDs: []string{wait}}
				}
			})
			if state == "retry held" {
				next := e.c.lookup(pending)
				next.RetryHeld = true
				e.c.mu.Lock()
				err := e.c.commitLocked("fixture hold", next)
				e.c.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}
			res, status := e.enqueue(prefix + e.clock.Add(time.Minute).UTC().Format(cronQueueMinute))
			if status != http.StatusCreated || res.ID == pending {
				t.Fatalf("reused undispatchable patrol %s: HTTP %d %+v", pending, status, res)
			}
		})
	}
}

func TestQueueCronMissingExecutorInstanceFallsBack(t *testing.T) {
	engine, _, _ := qxEnv(t)
	api := &APIServer{engines: map[string]*Engine{"test": engine}}
	t.Cleanup(api.Stop)
	if err := api.StartQueueExecutor(QueueExecutorConfig{Address: "127.0.0.1:0", CenterURL: "http://127.0.0.1:12345"}); err != nil {
		t.Fatal(err)
	}
	if engine.cronQueue.Load() != nil || api.queueTurns == nil {
		t.Error("unnamed executor must still accept turns without configuring cron enqueue")
	}

	// Check the execution guard separately from server wiring.
	engine.cronQueue.Store(&cronQueueDispatch{enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
		t.Error("unnamed executor attempted cron enqueue")
		return queueEnqueueResponse{}, http.StatusBadRequest, nil
	}})
	job := &CronJob{ID: "patrol", Project: "test", SessionKey: "test:chat:commander", Prompt: "patrol", QueueDispatch: true}
	if handled, err := engine.tryQueueCron(job, time.Now()); handled || err != nil {
		t.Fatalf("unnamed executor must allow local execution, handled=%v err=%v", handled, err)
	}
}

func TestQueueCronDoesNotFallbackOnHTTPRejectionOrBadAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		error  string
	}{
		{http.StatusLocked, "halted", "queue HTTP 423"},
		{http.StatusTooManyRequests, "session queue is full", "queue HTTP 429"},
		{http.StatusBadRequest, "invalid executor", "queue HTTP 400"},
		{http.StatusOK, "{", "decode cron enqueue acknowledgement"},
		{http.StatusCreated, `{"id":"bad/id"}`, "queue returned no item ID"},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			engine, _, agent := qxEnv(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			remote, err := newQueueRemote(QueuePeerConfig{URL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: remote.enqueueCron})
			job := &CronJob{ID: "patrol", Project: "test", SessionKey: "test:chat:commander", Prompt: "patrol", QueueDispatch: true}

			done := make(chan error, 1)
			go func() { done <- engine.ExecuteCronJob(job) }()
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), tc.error) {
					t.Fatalf("wrong enqueue error: %v", err)
				}
			case run := <-agent.started:
				run.s.finish("unexpected local result")
				<-done
				qxIdle(t, engine, job.SessionKey)
				t.Fatal("cron fell back to a local turn")
			case <-time.After(5 * time.Second):
				t.Fatal("cron returned neither an error nor a local turn")
			}
		})
	}
}

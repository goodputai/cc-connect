package core

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubReadCloser struct {
	readFn func([]byte) (int, error)
}

func (s *stubReadCloser) Read(p []byte) (int, error) { return s.readFn(p) }
func (s *stubReadCloser) Close() error               { return nil }

type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return true }

type deadlineRecordingResponseWriter struct {
	*httptest.ResponseRecorder
	mu        sync.Mutex
	calls     int
	setAt     time.Time
	deadlines []time.Time
}

func (w *deadlineRecordingResponseWriter) SetWriteDeadline(deadline time.Time) error {
	w.mu.Lock()
	w.calls++
	w.setAt = time.Now()
	w.deadlines = append(w.deadlines, deadline)
	w.mu.Unlock()
	return nil
}

// Group 1: production timeout ordering + real TCP net/http.Server slow body -> 408 + Connection: close.
func TestDecodeQueueJSON_TimeoutConstantsAndRealServerSlowBody(t *testing.T) {
	if queueHTTPDialTimeout != 5*time.Second ||
		queueHTTPReadHeaderTimeout != 10*time.Second ||
		queueHTTPTimeout != 15*time.Second ||
		queueHTTPReadTimeout != 20*time.Second ||
		queueHTTPWriteTimeout != 30*time.Second {
		t.Fatalf("unexpected timeout constants: dial=%v header=%v http=%v read=%v write=%v",
			queueHTTPDialTimeout, queueHTTPReadHeaderTimeout, queueHTTPTimeout, queueHTTPReadTimeout, queueHTTPWriteTimeout)
	}
	if !(queueHTTPDialTimeout < queueHTTPReadHeaderTimeout &&
		queueHTTPReadHeaderTimeout < queueHTTPTimeout &&
		queueHTTPTimeout < queueHTTPReadTimeout &&
		queueHTTPReadTimeout < queueHTTPWriteTimeout &&
		queueHTTPWriteTimeout < defaultQueueHTTPTimeouts.idle) {
		t.Fatal("timeout total order violated")
	}
	if defaultQueueHTTPTimeouts.readHeader != queueHTTPReadHeaderTimeout ||
		defaultQueueHTTPTimeouts.read != queueHTTPReadTimeout ||
		defaultQueueHTTPTimeouts.write != queueHTTPWriteTimeout ||
		defaultQueueHTTPTimeouts.idle != time.Minute {
		t.Fatalf("defaultQueueHTTPTimeouts mismatch: %+v", defaultQueueHTTPTimeouts)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /x/turns", func(w http.ResponseWriter, r *http.Request) {
		var req queueTurnRequest
		if !decodeQueueJSON(w, r, &req) {
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	api := &APIServer{}
	t.Cleanup(api.Stop)
	_, addr, err := api.startQueueHTTPWithTimeouts("127.0.0.1:0", mux, nil, queueHTTPTimeouts{
		readHeader: 200 * time.Millisecond,
		read:       120 * time.Millisecond,
		write:      time.Second,
		idle:       time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rawReq := "POST /x/turns HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"ite"
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	rawResp, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read response after slow body timeout: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(rawResp)), nil)
	if err != nil {
		t.Fatalf("parse response after slow body timeout: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	elapsed := time.Since(start)
	if elapsed >= time.Second {
		t.Fatalf("slow body response took %v; want < 1s", elapsed)
	}
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("status = %d (%q); want 408", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !resp.Close || !strings.Contains(strings.ToLower(string(rawResp)), "connection: close") {
		t.Fatalf("expected Connection: close (resp.Close=%v); raw=%q", resp.Close, string(rawResp))
	}
	if !strings.Contains(string(body), "request body read timeout") {
		t.Fatalf("body = %q; want request body read timeout", string(body))
	}
}

// Group 2: stream interruption / timeout errors during body read -> 408 + Connection: close.
func TestDecodeQueueJSON_ReadErrorsReturn408(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		wantMsg string
	}{
		{"unexpected_eof", io.ErrUnexpectedEOF, "request body read interrupted"},
		{"context_canceled", context.Canceled, "request body read interrupted"},
		{"net_timeout", timeoutNetError{}, "request body read timeout"},
		{"os_deadline", os.ErrDeadlineExceeded, "request body read timeout"},
		{"ctx_deadline", context.DeadlineExceeded, "request body read timeout"},
		{"generic_io_err", errors.New("connection reset by peer"), "request body read interrupted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sent := false
			req := httptest.NewRequest(http.MethodPost, "/x/turns", &stubReadCloser{
				readFn: func(p []byte) (int, error) {
					if !sent {
						sent = true
						n := copy(p, `{"item_id":`)
						return n, tc.err
					}
					return 0, tc.err
				},
			})
			req.ContentLength = -1
			rec := httptest.NewRecorder()
			var dst queueTurnRequest
			if decodeQueueJSON(rec, req, &dst) {
				t.Fatal("decodeQueueJSON succeeded on read error")
			}
			if rec.Code != http.StatusRequestTimeout {
				t.Fatalf("status = %d (%q); want 408", rec.Code, rec.Body.String())
			}
			if !strings.EqualFold(rec.Header().Get("Connection"), "close") {
				t.Fatalf("Connection = %q; want close", rec.Header().Get("Connection"))
			}
			if !strings.Contains(rec.Body.String(), tc.wantMsg) {
				t.Fatalf("body = %q; want substring %q", rec.Body.String(), tc.wantMsg)
			}
		})
	}
}

// Group 3: body > 1 MiB (both Phase 0 declared Content-Length fast reject and Phase 1 MaxBytesError) -> 413 + Connection: close.
func TestDecodeQueueJSON_BodyTooLargeReturns413(t *testing.T) {
	t.Run("phase0_declared_content_length_fast_reject", func(t *testing.T) {
		var readCalled atomic.Bool
		req := httptest.NewRequest(http.MethodPost, "/v1/queue/items", &stubReadCloser{
			readFn: func([]byte) (int, error) {
				readCalled.Store(true)
				return 0, errors.New("reader must not be read when ContentLength > limit")
			},
		})
		req.ContentLength = queueBodyLimit + 1
		rec := httptest.NewRecorder()
		var dst queueEnqueueRequest
		if decodeQueueJSON(rec, req, &dst) {
			t.Fatal("decodeQueueJSON succeeded on oversized ContentLength")
		}
		if readCalled.Load() {
			t.Fatal("Phase 0 read from body despite declared ContentLength > queueBodyLimit")
		}
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d (%q); want 413", rec.Code, rec.Body.String())
		}
		if !strings.EqualFold(rec.Header().Get("Connection"), "close") {
			t.Fatalf("Connection = %q; want close", rec.Header().Get("Connection"))
		}
		if !strings.Contains(rec.Body.String(), "request body too large") {
			t.Fatalf("body = %q; want request body too large", rec.Body.String())
		}
	})

	t.Run("phase1_chunked_stream_max_bytes_error", func(t *testing.T) {
		payload := append([]byte(`{"prompt":"`), bytes.Repeat([]byte("a"), queueBodyLimit+64)...)
		payload = append(payload, []byte(`"}`)...)
		req := httptest.NewRequest(http.MethodPost, "/v1/queue/items", io.NopCloser(bytes.NewReader(payload)))
		req.ContentLength = -1
		rec := httptest.NewRecorder()
		var dst queueEnqueueRequest
		if decodeQueueJSON(rec, req, &dst) {
			t.Fatal("decodeQueueJSON succeeded on oversized chunked stream")
		}
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d (%q); want 413", rec.Code, rec.Body.String())
		}
		if !strings.EqualFold(rec.Header().Get("Connection"), "close") {
			t.Fatalf("Connection = %q; want close", rec.Header().Get("Connection"))
		}
		if !strings.Contains(rec.Body.String(), "request body too large") {
			t.Fatalf("body = %q; want request body too large", rec.Body.String())
		}
	})
}

// Group 4: true JSON errors after complete body read -> deterministic 400.
func TestDecodeQueueJSON_InvalidJSONReturns400(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"whitespace_only", "   \n\t  "},
		{"truncated_complete_frame", `{"item_id":`},
		{"syntax_error", `{bad}`},
		{"type_error", `{"priority":123}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/queue/items", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			var dst queueEnqueueRequest
			if decodeQueueJSON(rec, req, &dst) {
				t.Fatalf("decodeQueueJSON succeeded on invalid JSON %q", tc.body)
			}
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d (%q); want 400", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "invalid JSON body") {
				t.Fatalf("body = %q; want invalid JSON body", rec.Body.String())
			}
		})
	}
}

// Group 5: 5s dial timeout wiring in newQueueRemote + wrapQueueDialContext deadline enforcement.
func TestDecodeQueueJSON_RemoteDialTimeoutWiringAndDeadline(t *testing.T) {
	remote, err := newQueueRemote(QueuePeerConfig{Name: "exec", URL: "http://127.0.0.1:9831"})
	if err != nil {
		t.Fatal(err)
	}
	if remote.client.Timeout != 15*time.Second {
		t.Fatalf("client.Timeout = %v; want 15s", remote.client.Timeout)
	}
	transport, ok := remote.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type = %T; want *http.Transport", remote.client.Transport)
	}
	if transport.Proxy != nil {
		t.Fatal("transport.Proxy must be nil for private queue peers")
	}
	dialer := newQueueDialer()
	if dialer.Timeout != 5*time.Second || dialer.KeepAlive != 30*time.Second {
		t.Fatalf("newQueueDialer() = {Timeout:%v KeepAlive:%v}; want 5s/30s", dialer.Timeout, dialer.KeepAlive)
	}
	defaultDialPtr := reflect.ValueOf(http.DefaultTransport.(*http.Transport).DialContext).Pointer()
	remoteDialPtr := reflect.ValueOf(transport.DialContext).Pointer()
	if remoteDialPtr == 0 || remoteDialPtr == defaultDialPtr {
		t.Fatalf("transport.DialContext pointer (%#x) must differ from DefaultTransport (%#x)", remoteDialPtr, defaultDialPtr)
	}

	var seenRemaining time.Duration
	var hasDeadline bool
	wrapped := wrapQueueDialContext(func(ctx context.Context, _, _ string) (net.Conn, error) {
		if dl, ok := ctx.Deadline(); ok {
			hasDeadline = true
			seenRemaining = time.Until(dl)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}, 40*time.Millisecond)

	parentCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	_, err = wrapped(parentCtx, "tcp", "10.255.255.1:9831")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wrapped dial err = %v; want context.DeadlineExceeded", err)
	}
	if !hasDeadline || seenRemaining <= 0 || seenRemaining > 100*time.Millisecond {
		t.Fatalf("inner dial deadline = (%v, %v); want ~40ms", hasDeadline, seenRemaining)
	}
	if elapsed >= 200*time.Millisecond {
		t.Fatalf("wrapped dial took %v; want < 200ms", elapsed)
	}
}

// Group 6: POST /v1/queue/dag/precheck slow body -> 408 on timeout, and SetWriteDeadline runs after decodeQueueJSON.
func TestDecodeQueueJSON_DAGPrecheckWriteDeadlineAfterDecode(t *testing.T) {
	env := newQCEnv(t, t.TempDir())
	mux := http.NewServeMux()
	env.c.register(mux)

	t.Run("real_tcp_slow_body_returns_408", func(t *testing.T) {
		api := &APIServer{}
		t.Cleanup(api.Stop)
		_, addr, err := api.startQueueHTTPWithTimeouts("127.0.0.1:0", mux, nil, queueHTTPTimeouts{
			readHeader: 200 * time.Millisecond,
			read:       120 * time.Millisecond,
			write:      time.Second,
			idle:       time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		raw := "POST /v1/queue/dag/precheck HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"tra"
		if _, err := io.WriteString(conn, raw); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		rawResp, err := io.ReadAll(conn)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(rawResp)), nil)
		if err != nil {
			t.Fatalf("parse response: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusRequestTimeout {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d (%q); want 408", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		if !resp.Close || !strings.Contains(strings.ToLower(string(rawResp)), "connection: close") {
			t.Fatalf("expected Connection: close (resp.Close=%v); raw=%q", resp.Close, string(rawResp))
		}
	})

	t.Run("write_deadline_set_only_after_decode_finishes", func(t *testing.T) {
		// 1) Failed body read must not call SetWriteDeadline at all.
		failRec := &deadlineRecordingResponseWriter{ResponseRecorder: httptest.NewRecorder()}
		failReq := httptest.NewRequest(http.MethodPost, "/v1/queue/dag/precheck", &stubReadCloser{
			readFn: func([]byte) (int, error) { return 0, timeoutNetError{} },
		})
		failReq.ContentLength = -1
		mux.ServeHTTP(failRec, failReq)
		if failRec.Code != http.StatusRequestTimeout {
			t.Fatalf("failed precheck body status = %d; want 408", failRec.Code)
		}
		if failRec.calls != 0 {
			t.Fatalf("SetWriteDeadline called %d times before decode failed; want 0", failRec.calls)
		}

		// 2) Slow valid body: SetWriteDeadline must occur after body read finishes, granting full budget.
		var readDoneAt time.Time
		step := 0
		slowReq := httptest.NewRequest(http.MethodPost, "/v1/queue/dag/precheck", &stubReadCloser{
			readFn: func(p []byte) (int, error) {
				if step == 0 {
					step++
					time.Sleep(60 * time.Millisecond)
					n := copy(p, `{}`)
					readDoneAt = time.Now()
					return n, io.EOF
				}
				return 0, io.EOF
			},
		})
		slowReq.ContentLength = -1
		slowRec := &deadlineRecordingResponseWriter{ResponseRecorder: httptest.NewRecorder()}
		mux.ServeHTTP(slowRec, slowReq)
		if slowRec.calls != 1 {
			t.Fatalf("SetWriteDeadline calls = %d; want 1", slowRec.calls)
		}
		if slowRec.setAt.Before(readDoneAt) {
			t.Fatalf("SetWriteDeadline ran before body decode completed (setAt=%v < readDoneAt=%v)", slowRec.setAt, readDoneAt)
		}
		budget := slowRec.deadlines[0].Sub(readDoneAt)
		if budget < queuePrecheckTimeout+4*time.Second {
			t.Fatalf("post-decode write budget = %v; want >= %v", budget, queuePrecheckTimeout+4*time.Second)
		}
	})
}

// Group 7a: reportTurn (remote + StartQueueCenter local closure) 408/429 retryable vs 400/413 queueReportGone.
func TestDecodeQueueJSON_ReportTurnAndLocalClosureStatusSemantics(t *testing.T) {
	var seq atomic.Int32
	statuses := []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusOK}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/turns/q_retry/started":
			idx := int(seq.Add(1)) - 1
			if idx >= len(statuses) {
				idx = len(statuses) - 1
			}
			w.WriteHeader(statuses[idx])
		case "/v1/turns/q_400/started":
			w.WriteHeader(http.StatusBadRequest)
		case "/v1/turns/q_413/started":
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	remote, err := newQueueRemote(QueuePeerConfig{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}

	// Remote 408 and 429 must be retryable (not queueReportGone); subsequent 200 succeeds.
	for i, label := range []string{"408", "429"} {
		err := remote.reportTurn(context.Background(), "q_retry", "started", queueTurnReport{TurnID: "t1"})
		var gone queueReportGone
		if err == nil || errors.As(err, &gone) {
			t.Fatalf("remote reportTurn #%d (%s) = %v; want retryable error (not queueReportGone)", i, label, err)
		}
	}
	if err := remote.reportTurn(context.Background(), "q_retry", "started", queueTurnReport{TurnID: "t1"}); err != nil {
		t.Fatalf("remote reportTurn retry after 408/429 = %v; want nil", err)
	}
	// Remote 400 and 413 must return queueReportGone immediately.
	for _, tc := range []struct {
		id     string
		status int
	}{
		{"q_400", http.StatusBadRequest},
		{"q_413", http.StatusRequestEntityTooLarge},
	} {
		err := remote.reportTurn(context.Background(), tc.id, "started", queueTurnReport{TurnID: "t1"})
		var gone queueReportGone
		if !errors.As(err, &gone) || gone.status != tc.status {
			t.Fatalf("remote reportTurn %s = %v; want queueReportGone(%d)", tc.id, err, tc.status)
		}
	}

	// Local StartQueueCenter closure via wrapLocalQueueReport.
	for _, tc := range []struct {
		status   int
		wantGone bool
	}{
		{http.StatusRequestTimeout, false},
		{http.StatusTooManyRequests, false},
		{http.StatusInternalServerError, false},
		{http.StatusBadRequest, true},
		{http.StatusRequestEntityTooLarge, true},
	} {
		localReport := wrapLocalQueueReport(func(string, string, queueTurnReport) (int, error) {
			return tc.status, fmt.Errorf("status %d", tc.status)
		})
		err := localReport(context.Background(), "q_local", "started", queueTurnReport{})
		var gone queueReportGone
		isGone := errors.As(err, &gone)
		if isGone != tc.wantGone {
			t.Fatalf("local closure HTTP %d: queueReportGone=%v (err=%v), want %v", tc.status, isGone, err, tc.wantGone)
		}
		if tc.wantGone && gone.status != tc.status {
			t.Fatalf("local closure HTTP %d: gone status = %d", tc.status, gone.status)
		}
	}
}

// Group 7b: startTurn (main 408 retry / 413 direct fail without fallback; PreemptStopAttempt & CancelStopPending 408 keep vs 400/413 clear).
func TestDecodeQueueJSON_StartTurnStatusSemantics(t *testing.T) {
	t.Run("main_408_retries_then_succeeds", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		var calls int
		e.answer = func(queueTurnRequest) (int, error) {
			calls++
			if calls == 1 {
				return http.StatusRequestTimeout, errors.New("executor returned HTTP 408: request body read timeout")
			}
			return http.StatusAccepted, nil
		}
		id := e.mustEnqueue("retry-408")
		e.c.step(context.Background())
		it := e.c.lookup(id)
		if it.Status != queueStatusRunning || it.StartedAt != nil {
			t.Fatalf("after 408: status=%s started=%v; want running with StartedAt==nil", it.Status, it.StartedAt)
		}
		e.c.step(context.Background())
		it = e.c.lookup(id)
		if it.Status != queueStatusRunning || it.StartedAt == nil || calls != 2 {
			t.Fatalf("after retry 202: status=%s started=%v calls=%d", it.Status, it.StartedAt, calls)
		}
	})

	t.Run("main_413_fails_directly_without_fallback", func(t *testing.T) {
		e := newQCEnv(t, t.TempDir())
		e.c.views = func() map[string]queueView {
			now := e.clock
			return map[string]queueView{
				qcLocal:  {Known: true, Reachable: true, FetchedAt: &now, Sessions: []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}}},
				"backup": {Known: true, Reachable: true, FetchedAt: &now, Sessions: []queueSession{{Project: qcProject, SessionKey: qcKey, State: "idle"}}},
			}
		}
		e.answer = func(queueTurnRequest) (int, error) {
			return http.StatusRequestEntityTooLarge, errors.New("executor returned HTTP 413: request body too large")
		}
		id := e.mustEnqueue("oversize-413", func(req *queueEnqueueRequest) {
			req.FallbackExecutors = []queueSource{{Instance: "backup", Project: qcProject, SessionKey: qcKey}}
		})
		e.c.step(context.Background())
		it := e.c.lookup(id)
		if it.Status != queueStatusQueued || it.Executor != nil || !strings.Contains(it.LastError, "413") ||
			it.Instance != qcLocal || it.FallbackIndex != 0 || len(e.sent) != 1 {
			t.Fatalf("after 413 with fallback: status=%s exec=%v lastErr=%q inst=%s fbIdx=%d sent=%d; want persisted failure without fallback",
				it.Status, it.Executor, it.LastError, it.Instance, it.FallbackIndex, len(e.sent))
		}
	})

	t.Run("preempt_stop_attempt_408_keeps_400_and_413_clear", func(t *testing.T) {
		for _, tc := range []struct {
			status   int
			wantKeep bool
		}{
			{http.StatusRequestTimeout, true},
			{http.StatusBadRequest, false},
			{http.StatusRequestEntityTooLarge, false},
		} {
			t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
				e := newQCEnv(t, t.TempDir())
				id := e.mustEnqueue("preempt-case")
				e.c.startTurn = func(_ context.Context, _ string, req queueTurnRequest) (queueTurnReport, int, error) {
					e.c.mu.Lock()
					cur := e.c.items[id].clone()
					cur.PreemptStopAttempt = req.Attempt
					if err := e.c.commitLocked("simulate preempt during dispatch", cur); err != nil {
						t.Fatal(err)
					}
					e.c.mu.Unlock()
					return queueTurnReport{}, tc.status, fmt.Errorf("executor returned HTTP %d", tc.status)
				}
				e.c.step(context.Background())
				it := e.c.lookup(id)
				kept := it.PreemptStopAttempt != ""
				if kept != tc.wantKeep {
					t.Fatalf("HTTP %d PreemptStopAttempt=%q (kept=%v); want kept=%v", tc.status, it.PreemptStopAttempt, kept, tc.wantKeep)
				}
			})
		}
	})

	t.Run("cancel_stop_pending_408_keeps_400_and_413_clear", func(t *testing.T) {
		for _, tc := range []struct {
			status   int
			wantKeep bool
		}{
			{http.StatusRequestTimeout, true},
			{http.StatusBadRequest, false},
			{http.StatusRequestEntityTooLarge, false},
		} {
			t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
				e := newQCEnv(t, t.TempDir())
				id := e.mustEnqueue("cancel-case")
				e.c.startTurn = func(_ context.Context, _ string, _ queueTurnRequest) (queueTurnReport, int, error) {
					if _, code, err := e.c.cancel(id, "test cancel during start"); err != nil || code != http.StatusOK {
						t.Fatalf("cancel = %d %v", code, err)
					}
					return queueTurnReport{}, tc.status, fmt.Errorf("executor returned HTTP %d", tc.status)
				}
				e.c.step(context.Background())
				it := e.c.lookup(id)
				if it.CancelStopPending != tc.wantKeep {
					t.Fatalf("HTTP %d CancelStopPending=%v; want %v", tc.status, it.CancelStopPending, tc.wantKeep)
				}
				if tc.wantKeep && it.StopRecheckAfter == nil {
					t.Fatalf("HTTP %d must set StopRecheckAfter when keeping CancelStopPending", tc.status)
				}
				if !tc.wantKeep && it.StopRecheckAfter != nil {
					t.Fatalf("HTTP %d must clear StopRecheckAfter when clearing CancelStopPending", tc.status)
				}
			})
		}
	})
}

// Group 7c: queueBotInbox.deliver 408 retries & recovers vs 400/413 permanent rejection.
func TestDecodeQueueJSON_BotInboxDeliverStatusSemantics(t *testing.T) {
	t.Run("408_keeps_on_disk_and_recovers_on_retry", func(t *testing.T) {
		const key = "test:chat:commander"
		e, base, _ := qxEnv(t)
		p := &botIngressTestPlatform{tqPlatform: base}
		e.platforms = []Platform{p}
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) == 1 {
				http.Error(w, "request body read timeout", http.StatusRequestTimeout)
				return
			}
			apiJSON(w, http.StatusCreated, queueEnqueueResponse{ID: "q_retry_ok"})
		}))
		defer server.Close()
		if err := e.EnableQueueBotIngress(t.TempDir(), "test-inst", server.URL); err != nil {
			t.Fatal(err)
		}
		e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: "m-408", Content: "ORDER-408", FromBot: true, UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
		e.queueBotInbox.flush(context.Background())
		pending, _ := filepath.Glob(filepath.Join(e.queueBotInbox.dir, "*.json"))
		if len(pending) != 1 || p.reply != "" {
			t.Fatalf("after 408: pending=%v reply=%q; want 1 pending file and no rejection reply", pending, p.reply)
		}
		e.queueBotInbox.flush(context.Background())
		pending, _ = filepath.Glob(filepath.Join(e.queueBotInbox.dir, "*.json"))
		if len(pending) != 0 || p.reply != "已转入队列 q_retry_ok" {
			t.Fatalf("after retry 201: pending=%v reply=%q", pending, p.reply)
		}
	})

	for _, tc := range []struct {
		status int
		msg    string
	}{
		{http.StatusBadRequest, "invalid JSON body"},
		{http.StatusRequestEntityTooLarge, "request body too large"},
	} {
		t.Run(fmt.Sprintf("%d_marks_failure_and_replies_rejection", tc.status), func(t *testing.T) {
			const key = "test:chat:commander"
			e, base, _ := qxEnv(t)
			p := &botIngressTestPlatform{tqPlatform: base}
			e.platforms = []Platform{p}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, tc.msg, tc.status)
			}))
			defer server.Close()
			if err := e.EnableQueueBotIngress(t.TempDir(), "test-inst", server.URL); err != nil {
				t.Fatal(err)
			}
			e.ReceiveMessage(p, &Message{Platform: "test", SessionKey: key, MessageID: fmt.Sprintf("m-%d", tc.status), Content: "ORDER", FromBot: true, UserID: "commander", ReplyCtx: tfContext{"chat", "", "root"}})
			e.queueBotInbox.flush(context.Background())
			pending, _ := filepath.Glob(filepath.Join(e.queueBotInbox.dir, "*.json"))
			failed, _ := filepath.Glob(filepath.Join(e.queueBotInbox.dir, "failed", "*.json"))
			if len(pending) != 0 || len(failed) != 1 {
				t.Fatalf("HTTP %d: pending=%v failed=%v; want 0 pending and 1 failed", tc.status, pending, failed)
			}
			wantSub := fmt.Sprintf("HTTP %d", tc.status)
			if !strings.Contains(p.reply, "队列拒绝接收这条消息：") || !strings.Contains(p.reply, wantSub) {
				t.Fatalf("HTTP %d reply = %q; want rejection containing %q", tc.status, p.reply, wantSub)
			}
		})
	}
}

// Group 7d: tryQueueCron 408 unavailable (local fallback for ordinary job, refuse split-brain for fallback job) vs 400/413 deterministic error.
func TestDecodeQueueJSON_TryQueueCronStatusSemantics(t *testing.T) {
	t.Run("408_ordinary_job_allows_local_fallback", func(t *testing.T) {
		engine, _, _ := qxEnv(t)
		engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
			return queueEnqueueResponse{}, http.StatusRequestTimeout, errors.New("queue HTTP 408: request body read timeout")
		}})
		job := &CronJob{ID: "patrol", Project: "test", SessionKey: "test:chat:commander", Prompt: "patrol", QueueDispatch: true}
		handled, err := engine.tryQueueCron(job, time.Now())
		if handled || err != nil {
			t.Fatalf("408 ordinary job = (handled=%v, err=%v); want (false, nil)", handled, err)
		}
	})

	t.Run("408_fallback_job_refuses_split_brain", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			primary *CronTarget
		}{
			{"primary_instance", &CronTarget{Instance: qcLocal, Project: "test", SessionKey: "test:chat:commander"}},
			{"mirror_instance", &CronTarget{Instance: "other", Project: "test", SessionKey: "test:chat:commander"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				engine, _, _ := qxEnv(t)
				engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
					return queueEnqueueResponse{}, http.StatusRequestTimeout, errors.New("queue HTTP 408: request body read timeout")
				}})
				job := &CronJob{
					ID: "patrol-fb", Project: "test", SessionKey: "test:chat:commander", Prompt: "patrol",
					QueueDispatch:     true,
					PrimaryExecutor:   tc.primary,
					FallbackExecutors: []CronTarget{{Instance: "backup", Project: "test", SessionKey: "test:chat:commander"}},
				}
				handled, err := engine.tryQueueCron(job, time.Now())
				if !handled || err == nil || !strings.Contains(err.Error(), "queue center unavailable") {
					t.Fatalf("408 fallback job (%s) = (handled=%v, err=%v); want handled=true with unavailable error", tc.name, handled, err)
				}
			})
		}
	})

	for _, status := range []int{http.StatusBadRequest, http.StatusRequestEntityTooLarge} {
		t.Run(fmt.Sprintf("%d_deterministic_error_no_local_fallback", status), func(t *testing.T) {
			engine, _, _ := qxEnv(t)
			engine.cronQueue.Store(&cronQueueDispatch{instance: qcLocal, enqueue: func(context.Context, queueEnqueueRequest) (queueEnqueueResponse, int, error) {
				return queueEnqueueResponse{}, status, fmt.Errorf("queue HTTP %d", status)
			}})
			job := &CronJob{ID: "patrol", Project: "test", SessionKey: "test:chat:commander", Prompt: "patrol", QueueDispatch: true}
			handled, err := engine.tryQueueCron(job, time.Now())
			if !handled || err == nil || !strings.Contains(err.Error(), fmt.Sprintf("queue HTTP %d", status)) {
				t.Fatalf("HTTP %d ordinary job = (handled=%v, err=%v); want handled=true with HTTP %d error", status, handled, err, status)
			}
		})
	}
}

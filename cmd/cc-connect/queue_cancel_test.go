package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestQueueCancelCLIHelper(t *testing.T) {
	if os.Getenv("CCQ_TEST_CANCEL_CLI") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			runQueue(os.Args[i+1:])
			return
		}
	}
	t.Fatal("missing CLI arguments")
}

func TestQueueCancelCLI(t *testing.T) {
	requests := make(chan string, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := r.Method + " " + r.URL.Path
		if r.Method == http.MethodGet {
			requests <- req
			_, _ = w.Write([]byte(`{"board":"A"}`))
			return
		}
		var body struct{ Reason string }
		err := json.NewDecoder(r.Body).Decode(&body)
		requests <- req + " " + body.Reason
		if err != nil || r.Method != http.MethodPost {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/v1/queue/items/q_done/cancel" {
			http.Error(w, "finished items cannot be changed", http.StatusConflict)
			return
		}
		_, _ = w.Write([]byte(`{"state":"取消"}`))
	}))
	defer server.Close()

	const queued = "POST /v1/queue/items/q_queued/cancel handoff"
	const board = "GET /v1/queue/items/q_queued"
	for _, tc := range []struct {
		name         string
		args         []string
		wantOutput   string
		wantError    string
		wantRequests []string
	}{
		{name: "queued", args: []string{"q_queued", "--reason", " handoff "}, wantOutput: "q_queued", wantRequests: []string{queued}},
		{name: "running", args: []string{"q_running", "--reason", "operator stop", "--center", server.URL}, wantOutput: "q_running", wantRequests: []string{"POST /v1/queue/items/q_running/cancel operator stop"}},
		{name: "reason_first", args: []string{"--reason", "handoff", "q_queued"}, wantOutput: "q_queued", wantRequests: []string{queued}},
		{name: "center_first", args: []string{"--center", server.URL, "q_queued", "--reason", "handoff"}, wantOutput: "q_queued", wantRequests: []string{queued}},
		{name: "reason_first_center_last", args: []string{"--reason", "handoff", "q_queued", "--center", server.URL}, wantOutput: "q_queued", wantRequests: []string{queued}},
		{name: "matching_board", args: []string{"--board", "A", "q_queued", "--reason", "handoff"}, wantOutput: "q_queued", wantRequests: []string{board, queued}},
		{name: "wrong_board", args: []string{"--reason", "handoff", "q_queued", "--board", "B"}, wantError: "is on board", wantRequests: []string{board}},
		{name: "done", args: []string{"q_done", "--reason", "too late"}, wantError: "queue HTTP 409", wantRequests: []string{"POST /v1/queue/items/q_done/cancel too late"}},
		{name: "end_of_flags", args: []string{"--reason=handoff", "--", "q_queued"}, wantOutput: "q_queued", wantRequests: []string{queued}},
		{name: "flag_after_separator", args: []string{"--", "q_queued", "--reason", "handoff"}, wantError: "unexpected argument"},
		{name: "separator_as_reason", args: []string{"--reason", "--", "q_queued", "--center", server.URL}, wantOutput: "q_queued", wantRequests: []string{"POST /v1/queue/items/q_queued/cancel --"}},
		{name: "extra_id", args: []string{"q_queued", "--reason", "handoff", "q_other"}, wantError: "unexpected argument"},
		{name: "missing_reason", args: []string{"q_running"}, wantError: "--reason is required"},
		{name: "blank_reason", args: []string{"q_running", "--reason", " "}, wantError: "--reason is required"},
		{name: "missing_id", args: []string{"--reason", "operator stop"}, wantError: "<q_ID>"},
		{name: "malformed_id", args: []string{"q_other/item", "--reason", "operator stop"}, wantError: "<q_ID>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			args := append([]string{"-test.run=^TestQueueCancelCLIHelper$", "--", "cancel"}, tc.args...)
			cmd := exec.CommandContext(ctx, os.Args[0], args...)
			cmd.Env = append(os.Environ(), "CCQ_TEST_CANCEL_CLI=1", "CCQ_CENTER="+server.URL)
			out, err := cmd.CombinedOutput()
			var gotRequests []string
			for len(requests) > 0 {
				gotRequests = append(gotRequests, <-requests)
			}
			if tc.wantError != "" {
				var status *exec.ExitError
				if !errors.As(err, &status) || status.ExitCode() != 1 || !strings.Contains(string(out), tc.wantError) {
					t.Fatalf("cancel = %v %s; want exit 1 with %q", err, out, tc.wantError)
				}
			} else if err != nil || !strings.Contains(string(out), tc.wantOutput) {
				t.Fatalf("cancel = %v %s; want %s", err, out, tc.wantOutput)
			}
			if !slices.Equal(tc.wantRequests, gotRequests) {
				t.Fatalf("requests = %q; want %q", gotRequests, tc.wantRequests)
			}
		})
	}
}

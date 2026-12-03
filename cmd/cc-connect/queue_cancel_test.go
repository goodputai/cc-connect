package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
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
	requests := make(chan string, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Reason string }
		err := json.NewDecoder(r.Body).Decode(&body)
		requests <- r.Method + " " + r.URL.Path + " " + body.Reason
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

	for _, tc := range []struct {
		name     string
		args     []string
		wantText string
		request  string
	}{
		{name: "queued", args: []string{"q_queued", "--reason", " handoff "}, request: "POST /v1/queue/items/q_queued/cancel handoff"},
		{name: "running", args: []string{"q_running", "--reason", "operator stop", "--center", server.URL}, request: "POST /v1/queue/items/q_running/cancel operator stop"},
		{name: "done", args: []string{"q_done", "--reason", "too late"}, request: "POST /v1/queue/items/q_done/cancel too late", wantText: "queue HTTP 409"},
		{name: "missing_reason", args: []string{"q_running"}, wantText: "--reason is required"},
		{name: "blank_reason", args: []string{"q_running", "--reason", " "}, wantText: "--reason is required"},
		{name: "missing_id", args: []string{"--reason", "operator stop"}, wantText: "<q_ID>"},
		{name: "malformed_id", args: []string{"q_other/item", "--reason", "operator stop"}, wantText: "<q_ID>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			args := append([]string{"-test.run=^TestQueueCancelCLIHelper$", "--", "cancel"}, tc.args...)
			cmd := exec.CommandContext(ctx, os.Args[0], args...)
			cmd.Env = append(os.Environ(), "CCQ_TEST_CANCEL_CLI=1", "CCQ_CENTER="+server.URL)
			out, err := cmd.CombinedOutput()
			if tc.wantText != "" {
				var status *exec.ExitError
				if !errors.As(err, &status) || status.ExitCode() != 1 || !strings.Contains(string(out), tc.wantText) {
					t.Fatalf("cancel = %v %s; want exit 1 with %q", err, out, tc.wantText)
				}
			} else if err != nil || !strings.Contains(string(out), tc.args[0]) {
				t.Fatalf("cancel = %v %s; want %s", err, out, tc.args[0])
			}
			select {
			case got := <-requests:
				if got != tc.request {
					t.Fatalf("request = %q; want %q", got, tc.request)
				}
			default:
				if tc.request != "" {
					t.Fatalf("did not send %q", tc.request)
				}
			}
		})
	}
}

package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"github.com/chenhg5/cc-connect/core"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseSessionNew_LazyFlagAndOmitEmpty(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		args := []string{"-p", "proj", "-s", "key", "--prompt", "hello"}
		if lazy {
			args = append(args, "--lazy")
		}
		opts, err := parseSessionNew(args)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(opts.Request)
		if err != nil || opts.Request.Lazy != lazy || bytes.Contains(raw, []byte(`"lazy"`)) != lazy {
			t.Fatal(string(raw), err)
		}
	}
}

func TestQueueRotateCLI_FlagsAndRequest(t *testing.T) {
	type request struct {
		core.RotateRequest
		Instance string `json:"instance"`
	}
	requests := make(chan request, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/fleet/rotate" {
			t.Errorf("bad path %s %s", r.Method, r.URL)
		}
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		requests <- req
		w.WriteHeader(202)
		_, _ = w.Write([]byte(`{"status":"SCHEDULED","target_session_id":"fresh"}`))
	}))
	defer server.Close()
	client, err := newQueueRotateClient(server.URL)
	if err != nil || client.http.Timeout != 50*time.Second {
		t.Fatal(client, err)
	}
	t.Setenv("CC_PROJECT", "proj")
	t.Setenv("CC_SESSION_KEY", "key")
	t.Setenv("CC_SESSION_ID", "do-not-forward")
	args := []string{"rotate", "--center", server.URL, "--instance", "remote", "-p", "proj", "-s", "key"}
	var out bytes.Buffer
	if err := queueCommand(append(args, "--prompt", "hello", "--json"), &out); err != nil {
		t.Fatal(err)
	}
	got := <-requests
	id, err := hex.DecodeString(got.RequestID)
	if err != nil || len(id) != 16 || got.Instance != "remote" || got.Project != "proj" || got.SessionKey != "key" || got.Handoff != "hello" || got.Lazy || got.ExpectedSessionID != "" || !json.Valid(out.Bytes()) || !strings.Contains(out.String(), "SCHEDULED") {
		t.Fatal(got, out.String())
	}
	file := filepath.Join(t.TempDir(), "handoff")
	if err := os.WriteFile(file, []byte("交接"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CCQ_CENTER", server.URL)
	if err := queueCommand([]string{"rotate", "--instance", "remote", "--project", "p", "--session", "s", "--handoff", file, "--lazy", "--request-id", "given", "--name", "fresh", "--expected-session-id", "old"}, &out); err != nil {
		t.Fatal(err)
	}
	got = <-requests
	if !got.Lazy || got.Name != "fresh" || got.ExpectedSessionID != "old" || got.RequestID != "given" || got.Handoff != "交接" || got.Project != "p" || got.SessionKey != "s" {
		t.Fatal(got)
	}
	for _, bad := range [][]string{append(args, "--prompt", "inline", "--handoff", file), append(args, "--prompt", strings.Repeat("x", 65537)), {"rotate", "--instance", "remote", "--prompt", "missing project and session"}, append(args, "--prompt", string([]byte{0xff}))} {
		if err := queueCommand(bad, &out); err == nil {
			t.Fatal("accepted invalid args")
		}
	}
}

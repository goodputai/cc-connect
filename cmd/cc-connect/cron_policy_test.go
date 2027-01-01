package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Exercise the real argument parser and exit status against an isolated Unix
// socket. A rejected invocation must never send a write to the daemon.
func cronTestDaemon(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the cron CLI talks to a Unix domain socket")
	}
	// t.TempDir can exceed the Unix socket path limit on macOS.
	dir, err := os.MkdirTemp("/tmp", "cron-cli-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := resolveSocketPath(dir)
	if err := os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler}
	go server.Serve(ln)
	t.Cleanup(func() { server.Close() })
	return dir
}

func invokeCronCLI(t *testing.T, dir string, exit int, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmdArgs := []string{"-test.run=^TestScheduledSessionCLIHelper$", "--", "cron", args[0], "--data-dir", dir}
	cmd := exec.CommandContext(ctx, os.Args[0], append(cmdArgs, args[1:]...)...)
	cmd.Env = append(os.Environ(), "CCQ_TEST_SCHEDULE_CLI=1", "CC_PROJECT=self", "CC_SESSION_KEY=test:chat:bot")
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != exit {
		t.Fatalf("cron %v: expected exit %d, got %v\n%s", args, exit, err, out)
	}
	return string(out)
}

func TestCronCLIWritePolicy(t *testing.T) {
	const old = `{"id":"abc","cron_expr":"*/30 * * * *","session_mode":"new_per_run","enabled":false}`
	const compliant = `{"id":"abc","cron_expr":"0 6 * * *","session_mode":"new_per_run","enabled":true}`
	for _, tc := range []struct {
		name        string
		args        []string
		policy, job string
		reject      string
		override    bool
		cliTZ       string
	}{
		{name: "old daemon uses strict defaults", args: []string{"add", "--cron", "0 6 * * *", "--prompt", "x"}, reject: "new_per_run"},
		{name: "old daemon accepts compliant add", args: []string{"add", "--cron", "0 6 * * *", "--prompt", "x", "--session-mode", "new_per_run"}},
		{name: "invalid policy response", args: []string{"add", "--cron", "0 6 * * *", "--prompt", "x", "--session-mode", "new_per_run"}, policy: "{", reject: "invalid /cron/policy"},
		{name: "daemon minimum", args: []string{"add", "--cron", "0 */2 * * *", "--prompt", "x", "--session-mode", "new_per_run"}, policy: `{"min_interval_mins":240}`, reject: "240"},
		{name: "UTC daemon London CLI", cliTZ: "Europe/London", args: []string{"add", "--cron", "0 */2 * * *", "--prompt", "x", "--session-mode", "new_per_run"}, policy: `{"time_zone":"UTC"}`},
		{name: "London daemon UTC CLI", cliTZ: "UTC", args: []string{"add", "--cron", "0 */2 * * *", "--prompt", "x", "--session-mode", "new_per_run"}, policy: `{"time_zone":"Europe/London"}`, reject: "interval 1h"},
		{name: "edit London daemon UTC CLI", cliTZ: "UTC", args: []string{"edit", "abc", "cron_expr", "0 */2 * * *"}, job: compliant, policy: `{"time_zone":"Europe/London"}`, reject: "interval 1h"},
		{name: "edit UTC daemon London CLI", cliTZ: "Europe/London", args: []string{"edit", "abc", "cron_expr", "0 */2 * * *"}, job: compliant, policy: `{"time_zone":"UTC"}`},
		{name: "explicit UTC", cliTZ: "Europe/London", args: []string{"edit", "abc", "cron_expr", "TZ=UTC 0 */2 * * *"}, job: compliant, policy: `{"time_zone":"Europe/London"}`},
		{name: "explicit London", cliTZ: "UTC", args: []string{"edit", "abc", "cron_expr", "CRON_TZ=Europe/London 0 */2 * * *"}, job: compliant, policy: `{"time_zone":"UTC"}`, reject: "interval 1h"},
		{name: "unknown daemon zone", args: []string{"edit", "abc", "cron_expr", "@daily"}, job: compliant, policy: `{"time_zone":"Invalid/Zone"}`, reject: "invalid /cron/policy time_zone"},
		{name: "description allowed", args: []string{"add", "--cron", "*/30 * * * *", "--prompt", "x", "--desc", "approved task"}, policy: `{"allowlist_desc_tokens":["approved"]}`},
		{name: "add override", args: []string{"add", "--cron", "*/30 * * * *", "--prompt", "x", "--override-policy"}, override: true},
		{name: "override cannot bypass syntax", args: []string{"add", "--cron", "invalid", "--prompt", "x", "--override-policy"}, reject: "invalid cron expression"},
		{name: "edit schedule", args: []string{"edit", "abc", "cron_expr", "*/30 * * * *"}, job: compliant, reject: "120"},
		{name: "edit session", args: []string{"edit", "abc", "session_mode", "reuse"}, job: compliant, reject: "new_per_run"},
		{name: "enable old job", args: []string{"edit", "abc", "enabled", "true"}, job: old, reject: "120"},
		{name: "edit allowed id", args: []string{"edit", "abc", "enabled", "true"}, job: old, policy: `{"allowlist_ids":["abc"]}`},
		{name: "edit override", args: []string{"edit", "abc", "enabled", "true", "--override-policy"}, job: old, override: true},
		{name: "disable old job", args: []string{"edit", "abc", "enabled", "false"}},
		{name: "ordinary cleanup", args: []string{"edit", "abc", "description", "cleanup"}},
		{name: "reflection alias", args: []string{"edit", "abc", "CronExpr", "*/30 * * * *"}, reject: "CronExpr"},
		{name: "read only start", args: []string{"edit", "abc", "last_started_at", "2027-01-01T03:15:00Z", "--override-policy"}, reject: "last_started_at"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.cliTZ != "" {
				t.Setenv("TZ", tc.cliTZ)
			}
			var posts atomic.Int32
			dir := cronTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET /cron/policy":
					if tc.args[0] == "edit" && tc.job == "" {
						t.Error("cleanup should not fetch a policy")
					}
					if tc.policy == "" {
						http.NotFound(w, r)
						return
					}
					io.WriteString(w, tc.policy)
				case "GET /cron/info":
					if tc.job == "" || r.URL.Query().Get("id") != "abc" {
						t.Errorf("unexpected info: %s", r.URL)
					}
					io.WriteString(w, tc.job)
				case "POST /cron/" + tc.args[0]:
					posts.Add(1)
					var body map[string]any
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if _, ok := body["time_zone"]; ok {
						t.Errorf("daemon clock included in a write: %v", body)
					}
					if flag, ok := body["override_policy"]; (ok || tc.override) && flag != tc.override {
						t.Errorf("expected override_policy=%v, got %v", tc.override, body)
					}
					io.WriteString(w, compliant)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			})
			if tc.reject != "" {
				out := invokeCronCLI(t, dir, 1, tc.args...)
				if posts.Load() != 0 || !strings.Contains(out, tc.reject) {
					t.Fatalf("expected local rejection %q, got %d POSTs: %s", tc.reject, posts.Load(), out)
				}
			} else {
				invokeCronCLI(t, dir, 0, tc.args...)
				if posts.Load() != 1 {
					t.Errorf("expected one POST, got %d", posts.Load())
				}
			}
		})
	}
}

func TestCronCLIInvalidAddWithoutDaemon(t *testing.T) {
	out := invokeCronCLI(t, t.TempDir(), 1, "add", "--cron", "*/30 * * * *", "--session-mode", "new_per_run", "--prompt", "x")
	if !strings.Contains(out, "120") {
		t.Errorf("missing default interval guidance: %s", out)
	}
}

func TestCronCLILastStartedAt(t *testing.T) {
	const start = "2027-01-01T03:15:00.123Z"
	const running = `{"id":"running","last_started_at":"` + start + `","last_run":"2026-12-31T03:22:35Z"}`
	const idle = `{"id":"idle","last_started_at":"0001-01-01T00:00:00Z","last_run":"0001-01-01T00:00:00Z"}`
	dir := cronTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cron/list":
			io.WriteString(w, "["+running+","+idle+"]")
		case "/cron/info":
			switch r.URL.Query().Get("id") {
			case "running":
				io.WriteString(w, running)
			case "idle":
				io.WriteString(w, idle)
			default:
				io.WriteString(w, `{"id":"legacy"}`)
			}
		default:
			http.NotFound(w, r)
		}
	})
	list := invokeCronCLI(t, dir, 0, "list")
	if !strings.Contains(list, "last_started_at="+start) || !strings.Contains(list, "last_started_at=-") || strings.Contains(list, "0001-") {
		t.Errorf("list: %s", list)
	}
	full := invokeCronCLI(t, dir, 0, "info", "running")
	if !strings.Contains(full, `"last_started_at": "`+start+`"`) || !strings.Contains(full, `"last_run": "2026-12-31T03:22:35Z"`) {
		t.Errorf("info: %s", full)
	}
	if out := invokeCronCLI(t, dir, 0, "info", "running", "last_started_at"); !strings.HasPrefix(out, start+"\n") {
		t.Errorf("started: %s", out)
	}
	if out := invokeCronCLI(t, dir, 0, "info", "idle", "last_started_at"); !strings.HasPrefix(out, "null\n") {
		t.Errorf("idle: %s", out)
	}
	if out := invokeCronCLI(t, dir, 0, "info", "legacy"); !strings.Contains(out, `"last_started_at": null`) {
		t.Errorf("legacy: %s", out)
	}
}

func TestCronCLIDaemonLocalClock(t *testing.T) {
	if _, err := os.Stat("/etc/localtime"); os.IsNotExist(err) {
		t.Skip("system does not have a local zone file")
	}
	dir := cronTestDaemon(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"time_zone":"Local"}`)
	})
	policy, err := getCronPolicy(resolveSocketPath(dir))
	if err != nil || policy.Location == nil || policy.Location == time.Local || policy.Location.String() != "Local" {
		t.Fatalf("expected the host zone independent of process TZ, got %+v, %v", policy, err)
	}
}

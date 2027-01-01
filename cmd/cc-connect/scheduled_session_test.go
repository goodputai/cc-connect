package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type scheduledCLIPlatform struct{}

func (scheduledCLIPlatform) Name() string                             { return "feishu" }
func (scheduledCLIPlatform) Start(core.MessageHandler) error          { return nil }
func (scheduledCLIPlatform) Reply(context.Context, any, string) error { return nil }
func (scheduledCLIPlatform) Send(context.Context, any, string) error  { return nil }
func (scheduledCLIPlatform) Stop() error                              { return nil }

func (p scheduledCLIPlatform) ScheduledSessionGroup(key string) (string, bool) {
	platform, chat, _ := core.ParseSessionKey(key)
	if platform != p.Name() {
		return "", false
	}
	return chat, false
}

func TestScheduledSessionCLIHelper(t *testing.T) {
	if os.Getenv("CCQ_TEST_SCHEDULE_CLI") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" && i+1 < len(os.Args) {
			switch os.Args[i+1] {
			case "cron":
				runCron(os.Args[i+2:])
			case "timer":
				runTimer(os.Args[i+2:])
			default:
				t.Fatalf("unknown command: %s", os.Args[i+1])
			}
			return
		}
	}
	t.Fatal("missing CLI arguments")
}

func TestScheduledSessionAddCLI(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the scheduling CLI talks to a Unix domain socket")
	}
	const own, other = "feishu:oc_pdr:ou_self", "feishu:oc_pdr:ou_other_bot"
	dir := t.TempDir()
	path := filepath.Join(dir, "sessions.json")
	core.NewSessionManager(path).GetOrCreateActive(own)
	engine := core.NewEngine("self", &stubMainAgent{}, []core.Platform{scheduledCLIPlatform{}}, path, core.LangEnglish)
	t.Cleanup(func() { _ = engine.Stop() })
	api, err := core.NewAPIServer(dir)
	if err != nil {
		t.Fatal(err)
	}
	api.RegisterEngine("self", engine)
	cronStore, err := core.NewCronStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	timerStore, err := core.NewTimerStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cron := core.NewCronScheduler(cronStore)
	timer := core.NewTimerScheduler(timerStore)
	api.SetCronScheduler(cron)
	api.SetTimerScheduler(timer)
	api.Start()
	t.Cleanup(api.Stop)
	t.Cleanup(cron.Stop)
	t.Cleanup(timer.Stop)

	for _, name := range []string{"cron", "timer"} {
		for _, tc := range []struct {
			name, env, flag string
			wantReject      bool
		}{
			{name: "implicit registered target"},
			{name: "explicit flag overrides conflicting env", env: other, flag: own},
			{name: "reject foreign explicit flag", env: own, flag: other, wantReject: true},
			{name: "reject foreign env", env: other, wantReject: true},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				beforeCron, beforeTimer := len(cronStore.List()), len(timerStore.List())
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				args := []string{"-test.run=^TestScheduledSessionCLIHelper$", "--", name, "add",
					"--data-dir", dir, "--prompt", "check status"}
				if name == "cron" {
					args = append(args, "--cron", "0 9 * * *", "--session-mode", "new_per_run")
				} else {
					args = append(args, "--delay", "2h")
				}
				if tc.flag != "" {
					args = append(args, "--session-key", tc.flag)
				}
				cmd := exec.CommandContext(ctx, os.Args[0], args...)
				cmd.Env = append(os.Environ(), "CCQ_TEST_SCHEDULE_CLI=1", "CC_PROJECT=self", "CC_SESSION_KEY="+tc.env)
				out, err := cmd.CombinedOutput()
				if tc.wantReject {
					var exit *exec.ExitError
					if !errors.As(err, &exit) || exit.ExitCode() != 1 ||
						!strings.Contains(string(out), "suffix is not registered") ||
						!strings.Contains(string(out), own) {
						t.Fatalf("CLI did not print the corrected key and exit 1: %v\n%s", err, out)
					}
					if len(cronStore.List()) != beforeCron || len(timerStore.List()) != beforeTimer {
						t.Fatal("failed CLI invocation wrote a job")
					}
					return
				}
				if err != nil || !strings.Contains(string(out), "created:") {
					t.Fatalf("CLI creation failed: %v\n%s", err, out)
				}
				if name == "cron" {
					jobs := cronStore.List()
					if len(jobs) != beforeCron+1 || jobs[len(jobs)-1].SessionKey != own {
						t.Fatalf("cron did not store the intended key: %+v", jobs)
					}
				} else {
					jobs := timerStore.List()
					if len(jobs) != beforeTimer+1 || jobs[len(jobs)-1].SessionKey != own {
						t.Fatalf("timer did not store the intended key: %+v", jobs)
					}
				}
			})
		}
	}
}

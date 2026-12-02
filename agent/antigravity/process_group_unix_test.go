//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package antigravity

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestIndependentReview_CloseReapsGroupAfterParentExits(t *testing.T) {
	t.Setenv("AGY_REVIEW_DIR", t.TempDir())
	wd := os.Getenv("AGY_REVIEW_DIR")
	s, err := newAntigravitySession(context.Background(), "/bin/sh", []string{"-c", `
		read -r line
		sh -c 'trap "" TERM; echo $$ > "$AGY_REVIEW_DIR/descendant"; i=0; while [ "$i" -lt 100 ] && [ ! -e "$AGY_REVIEW_DIR/release" ]; do sleep 0.05; i=$((i+1)); done' </dev/null >/dev/null 2>&1 &
		while [ ! -s "$AGY_REVIEW_DIR/descendant" ]; do sleep 0.01; done
		printf '%s\n' '{"event":"init","conversation_id":"independent-review"}'
		while :; do sleep 1; done
	`, "review"}, wd, "", "yolo", "", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.Close()
		_ = os.WriteFile(filepath.Join(wd, "release"), nil, 0600)
	})
	if err := s.Send("one active isolated turn", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.Events():
	case <-time.After(4 * time.Second):
		t.Fatal("helper did not start")
	}
	contents, err := os.ReadFile(filepath.Join(wd, "descendant"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(contents)))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A terminated orphan can briefly be a zombie until init reaps it.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		status, _ := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
		if strings.HasPrefix(strings.TrimSpace(string(status)), "Z") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("session Close returned with live process-group descendant PID %d", pid)
}

func TestR2ProcessGroupSignalsOnlyBeforeReap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", "exit 0")
	count := 0
	stop, wait, err := startAgyProcessGroup(cmd, func(pid int, sig syscall.Signal) error {
		count++
		if cmd.ProcessState != nil {
			// Do not send a real signal in the unsafe negative control.
			t.Error("group signal attempted after leader reap")
			return nil
		}
		if err := waitAgyLeaderExit(cmd.Process.Pid); err != nil {
			t.Errorf("leader is no longer waitable during group cleanup: %v", err)
			return err
		}
		if pid != -cmd.Process.Pid || sig != syscall.SIGKILL {
			t.Errorf("cleanup signal (%d, %v) does not target the leader's group", pid, sig)
			return nil
		}
		return syscall.Kill(pid, sig)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wait(); err != nil || cmd.ProcessState == nil {
		t.Fatalf("expected a normal reap after group cleanup: %v", err)
	}
	if count != 1 {
		t.Fatalf("group cleanup before leader reap used %d signals, want 1", count)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Cancel(); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatal("stop or cancel sent another signal to the retired group")
	}
}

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
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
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
	pid := readGroupDescendantPID(t, wd)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertGroupDescendantExited(t, pid)
}

func readGroupDescendantPID(t *testing.T, dir string) int {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join(dir, "descendant"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(contents)))
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func assertGroupDescendantExited(t *testing.T, pid int) {
	t.Helper()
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
	stop, wait, err := startAgyProcessGroup(cmd, waitAgyLeaderExit, func(pid int, sig syscall.Signal) error {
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

func TestR3ObservationErrorStillCleansGroupBeforeReap(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `
		trap '' TERM
		read -r line
		sh -c 'trap "" TERM; echo $$ > descendant; i=0; while [ "$i" -lt 100 ] && [ ! -e release ]; do sleep 0.05; i=$((i+1)); done' </dev/null >/dev/null 2>&1 &
		while [ ! -s descendant ]; do sleep 0.01; done
		printf '%s\n' '{"event":"init","conversation_id":"observe-error"}'
		while [ ! -e release ]; do sleep 0.05; done
	`)
	cmd.Dir = dir
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, writer, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		t.Fatal(err)
	}
	cmd.Stdout = writer
	var stderr agyStderr
	cmd.Stderr = &stderr

	failObserver := make(chan struct{})
	var allowFailure sync.Once
	var killedBeforeReap atomic.Bool
	stop, wait, err := startAgyProcessGroup(cmd, func(int) error {
		<-failObserver
		return syscall.EMFILE
	}, func(pid int, sig syscall.Signal) error {
		if sig == syscall.SIGKILL {
			if cmd.ProcessState != nil {
				t.Error("observation fallback signalled an already reaped group")
				return nil
			}
			if pid != -cmd.Process.Pid {
				t.Errorf("fallback signalled PID %d instead of the entire group", pid)
				return nil
			}
			killedBeforeReap.Store(true)
		}
		err := syscall.Kill(pid, sig)
		if sig == syscall.SIGTERM {
			// Both processes ignore TERM. Fail observation only once Close
			// has tried to stop the active, fully started process group.
			allowFailure.Do(func() { close(failObserver) })
		}
		return err
	})
	_ = writer.Close()
	if err != nil {
		_ = stdout.Close()
		_ = stdin.Close()
		t.Fatal(err)
	}
	s := &antigravitySession{
		cmd: cmd, stdin: stdin, ctx: ctx, cancel: cancel, cancelCommand: cancel,
		stopProcess: stop, events: make(chan core.Event, 8), done: make(chan struct{}), workDir: dir,
		closing: make(chan struct{}),
	}
	s.alive.Store(true)
	go s.readLoop(stdout, &stderr, wait)
	t.Cleanup(func() {
		_ = os.WriteFile(filepath.Join(dir, "release"), nil, 0600)
		allowFailure.Do(func() { close(failObserver) })
		_ = s.Close()
	})
	if err := s.Send("start tool", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case evt := <-s.Events():
		if evt.SessionID != "observe-error" {
			t.Fatalf("child did not reach ready state: %+v", evt)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("agent did not start its descendant")
	}
	pid := readGroupDescendantPID(t, dir)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertGroupDescendantExited(t, pid)
	if cmd.ProcessState == nil || !killedBeforeReap.Load() {
		t.Fatal("observation failure did not clean the group before leader reap")
	}
}

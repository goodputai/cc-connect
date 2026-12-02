//go:build unix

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
		sh -c 'trap "" TERM; echo $$ > "$AGY_REVIEW_DIR/descendant"; while :; do sleep 0.05; done' </dev/null >/dev/null 2>&1 &
		while [ ! -s "$AGY_REVIEW_DIR/descendant" ]; do sleep 0.01; done
		printf '%s\n' '{"event":"init","conversation_id":"independent-review"}'
		while :; do sleep 1; done
	`, "review"}, wd, "", "yolo", "", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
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
	t.Cleanup(func() { _ = syscall.Kill(-s.cmd.Process.Pid, syscall.SIGKILL) })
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

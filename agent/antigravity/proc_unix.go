//go:build unix

package antigravity

import (
	"errors"
	"os"
	"os/exec"
	"sync"
	"syscall"
)

// Start agy in its own group. Even after Wait reaps the leader, the
// positive PID still names the group for as long as a descendant survives.
func startAgyProcess(cmd *exec.Cmd) (stop, cleanup func() error, err error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var mu sync.Mutex
	cleaned := false
	signal := func(sig syscall.Signal, final bool) error {
		mu.Lock()
		defer mu.Unlock()
		if cleaned {
			return nil
		}
		cleaned = final
		return signalProcessGroup(cmd, sig)
	}
	cmd.Cancel = func() error { return signal(syscall.SIGKILL, false) }
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	return func() error { return signal(syscall.SIGTERM, false) },
		func() error { return signal(syscall.SIGKILL, true) }, nil
}

// signalProcessGroup sends sig to the entire process group rooted at cmd.
// Returns nil if the group is already gone.
func signalProcessGroup(cmd *exec.Cmd, sig syscall.Signal) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	if err := syscall.Kill(-cmd.Process.Pid, sig); err != nil &&
		!errors.Is(err, os.ErrProcessDone) &&
		!errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

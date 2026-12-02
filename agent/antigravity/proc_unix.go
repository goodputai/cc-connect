//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package antigravity

import (
	"errors"
	"log/slog"
	"os/exec"
	"sync"
	"syscall"
)

func startAgyProcess(cmd *exec.Cmd) (func() error, func() error, error) {
	return startAgyProcessGroup(cmd, syscall.Kill)
}

func startAgyProcessGroup(cmd *exec.Cmd, kill func(int, syscall.Signal) error) (stop, wait func() error, err error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var mu sync.Mutex
	retired := false
	signalGroup := func(sig syscall.Signal) error {
		err := kill(-cmd.Process.Pid, sig)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	signal := func(sig syscall.Signal) error {
		mu.Lock()
		defer mu.Unlock()
		if retired {
			return nil
		}
		return signalGroup(sig)
	}
	cmd.Cancel = func() error { return signal(syscall.SIGKILL) }
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	wait = func() error {
		observed := waitAgyLeaderExit(cmd.Process.Pid)
		mu.Lock()
		retired = true
		var cleanupErr error
		if observed == nil {
			// Our sole reaper is cmd.Wait below. The exited leader still
			// owns its PID/PGID until then, even if its group has no peers.
			cleanupErr = signalGroup(syscall.SIGKILL)
		}
		mu.Unlock()
		if observed != nil {
			slog.Warn("antigravitySession: cannot observe group leader before reap", "error", observed)
			_ = cmd.Process.Kill()
		}
		if cleanupErr != nil {
			slog.Warn("antigravitySession: clean up process group", "error", cleanupErr)
		}
		return cmd.Wait()
	}
	return func() error { return signal(syscall.SIGTERM) }, wait, nil
}

//go:build aix || solaris

package antigravity

import (
	"os/exec"
	"syscall"
)

// Without a native non-reaping exit observer on these targets, retain
// the stdlib's safe single-process lifecycle for custom agy launchers.
func startAgyProcess(cmd *exec.Cmd) (func() error, func() error, error) {
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	return func() error { return cmd.Process.Signal(syscall.SIGTERM) }, cmd.Wait, nil
}

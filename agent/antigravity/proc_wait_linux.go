//go:build linux

package antigravity

import (
	"errors"

	"golang.org/x/sys/unix"
)

// WNOWAIT leaves the leader waitable so that cmd.Wait remains the sole reaper.
func waitAgyLeaderExit(pid int) error {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

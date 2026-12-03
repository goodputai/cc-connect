//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package antigravity

import (
	"errors"
	"syscall"

	"golang.org/x/sys/unix"
)

// NOTE_EXIT observes an exit without reaping. If the leader exits before
// registration, EVFILT_PROC returns ESRCH for the still-unreaped child.
func waitAgyLeaderExit(pid int) error {
	syscall.ForkLock.RLock()
	queue, err := unix.Kqueue()
	if err == nil {
		unix.CloseOnExec(queue)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return err
	}
	defer unix.Close(queue)
	var change, event [1]unix.Kevent_t
	unix.SetKevent(&change[0], pid, unix.EVFILT_PROC, unix.EV_ADD|unix.EV_ONESHOT)
	change[0].Fflags = unix.NOTE_EXIT
	for {
		_, err = unix.Kevent(queue, change[:], nil, nil)
		switch {
		case errors.Is(err, unix.ESRCH):
			return nil
		case errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			return err
		}
		break
	}
	for {
		n, err := unix.Kevent(queue, nil, event[:], nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n != 0 {
			return nil
		}
	}
}

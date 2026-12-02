//go:build windows

package antigravity

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// A Job Object keeps tracking descendants after the parent exits. Start the
// leader suspended so that it cannot create a child before joining the job.
func startAgyProcess(cmd *exec.Cmd) (func() error, func() error, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("create agy job: %w", err)
	}
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		_ = windows.CloseHandle(job)
		return nil, nil, fmt.Errorf("configure agy job: %w", err)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_SUSPENDED}
	var mu sync.Mutex
	terminate := func() error {
		mu.Lock()
		defer mu.Unlock()
		if job == 0 {
			return os.ErrProcessDone
		}
		// The job may not have been assigned yet if the context was canceled
		// while starting. Killing the leader also covers that window.
		jobErr := windows.TerminateJobObject(job, 1)
		procErr := cmd.Process.Kill()
		if errors.Is(procErr, os.ErrProcessDone) {
			procErr = nil
		}
		return errors.Join(jobErr, procErr)
	}
	cmd.Cancel = terminate
	if err := cmd.Start(); err != nil {
		_ = windows.CloseHandle(job)
		return nil, nil, err
	}
	if err := assignAndResumeAgy(job, uint32(cmd.Process.Pid)); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = windows.CloseHandle(job)
		return nil, nil, err
	}
	// Wait has joined the exec cancellation goroutine before closing this
	// handle. KILL_ON_JOB_CLOSE also clears descendants after a normal exit.
	return func() error {
			err := terminate()
			if errors.Is(err, os.ErrProcessDone) {
				return nil
			}
			return err
		}, func() error {
			err := cmd.Wait()
			mu.Lock()
			closeErr := windows.CloseHandle(job)
			job = 0
			mu.Unlock()
			if closeErr != nil {
				slog.Warn("antigravitySession: close process job", "error", closeErr)
			}
			return err
		}, nil
}

func assignAndResumeAgy(job windows.Handle, pid uint32) error {
	process, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, pid)
	if err != nil {
		return fmt.Errorf("open suspended agy process: %w", err)
	}
	defer windows.CloseHandle(process)
	if err := windows.AssignProcessToJobObject(job, process); err != nil {
		return fmt.Errorf("assign agy process to job: %w", err)
	}

	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return fmt.Errorf("find suspended agy thread: %w", err)
	}
	defer windows.CloseHandle(snapshot)
	entry := windows.ThreadEntry32{Size: uint32(unsafe.Sizeof(windows.ThreadEntry32{}))}
	for err = windows.Thread32First(snapshot, &entry); err == nil; err = windows.Thread32Next(snapshot, &entry) {
		if entry.OwnerProcessID != pid {
			continue
		}
		thread, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
		if err != nil {
			return fmt.Errorf("open suspended agy thread: %w", err)
		}
		defer windows.CloseHandle(thread)
		if _, err := windows.ResumeThread(thread); err != nil {
			return fmt.Errorf("resume agy thread: %w", err)
		}
		return nil
	}
	return fmt.Errorf("find primary thread for agy PID %d: %w", pid, err)
}

//go:build darwin || freebsd || linux

package subprocess

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const waitDelay = 250 * time.Millisecond

// ResponseFDSupported reports whether function responses can be read from file descriptor 3.
func ResponseFDSupported() bool { return true }

func Configure(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = waitDelay
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		return killGroup(cmd.Process.Pid)
	}
}

func Cleanup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	err := killGroup(cmd.Process.Pid)
	if errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

func killGroup(pid int) error {
	err := syscall.Kill(-pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.EPERM) && groupExited(pid) {
		return os.ErrProcessDone
	}
	return err
}

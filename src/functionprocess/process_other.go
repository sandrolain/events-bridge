//go:build !darwin && !freebsd && !linux

package functionprocess

import (
	"os"
	"os/exec"
	"time"
)

func Configure(cmd *exec.Cmd) { cmd.WaitDelay = 250 * time.Millisecond }

func Cleanup(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	if err := cmd.Process.Kill(); err != nil && err != os.ErrProcessDone {
		return err
	}
	return nil
}

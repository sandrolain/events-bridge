//go:build !darwin && !freebsd && !linux

package functionprocess

import (
	"os"
	"os/exec"
	"time"
)

// ResponseFDSupported is false here: function responses need file descriptor 3.
func ResponseFDSupported() bool { return false }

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

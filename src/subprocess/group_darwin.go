package subprocess

import "golang.org/x/sys/unix"

// Values of sys/proc.h.
const (
	zombieState = 5      // SZOMB
	exitingFlag = 0x2000 // P_WEXIT
)

// groupExited reports whether every process left in the group has exited or is exiting. macOS refuses a signal
// to such a group with EPERM, the same error as for a process of another user.
func groupExited(pgid int) bool {
	processes, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		return false
	}
	for i := range processes {
		if processes[i].Proc.P_stat != zombieState && processes[i].Proc.P_flag&exitingFlag == 0 {
			return false
		}
	}
	return true
}

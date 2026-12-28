package subprocess

import "golang.org/x/sys/unix"

const zombieState = 5 // SZOMB in sys/proc.h

// groupExited reports whether every process left in the group has exited. macOS refuses a signal
// to such a group with EPERM, the same error as for a process of another user.
func groupExited(pgid int) bool {
	processes, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		return false
	}
	for i := range processes {
		if processes[i].Proc.P_stat != zombieState {
			return false
		}
	}
	return true
}

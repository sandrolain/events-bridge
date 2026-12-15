//go:build linux

package functionprocess

import (
	"fmt"
	"math"

	"golang.org/x/sys/unix"
)

// ApplyLimits sets the resource limits of a running process. The limits take effect after the
// process has started, so the window between start and the call is not covered.
func ApplyLimits(pid int, limits Limits) error {
	if limits.AddressSpace > 0 {
		if err := unix.Prlimit(pid, unix.RLIMIT_AS, &unix.Rlimit{Cur: limits.AddressSpace, Max: limits.AddressSpace}, nil); err != nil {
			return fmt.Errorf("set address space limit: %w", err)
		}
	}
	if limits.CPUTime > 0 {
		seconds := uint64(math.Ceil(limits.CPUTime.Seconds()))
		if err := unix.Prlimit(pid, unix.RLIMIT_CPU, &unix.Rlimit{Cur: seconds, Max: seconds}, nil); err != nil {
			return fmt.Errorf("set CPU time limit: %w", err)
		}
	}
	return nil
}

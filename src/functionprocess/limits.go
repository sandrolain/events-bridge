package functionprocess

import "time"

// Limits bounds the resources of one function process. A zero field means no limit.
type Limits struct {
	// AddressSpace caps the virtual address space in bytes.
	AddressSpace uint64
	// CPUTime caps the CPU time; the process is signalled when it is exceeded.
	CPUTime time.Duration
}

// Enabled reports whether any limit is set.
func (l Limits) Enabled() bool { return l.AddressSpace > 0 || l.CPUTime > 0 }

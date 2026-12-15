//go:build !linux

package functionprocess

import "errors"

// ApplyLimits fails when limits are requested, because resource limits are implemented on Linux only.
func ApplyLimits(_ int, limits Limits) error {
	if limits.AddressSpace > 0 || limits.CPUTime > 0 {
		return errors.New("function resource limits are supported on Linux only")
	}
	return nil
}

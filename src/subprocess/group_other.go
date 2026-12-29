//go:build freebsd || linux

package subprocess

// groupExited is only needed on macOS: other systems accept a signal to a group of exited processes.
func groupExited(int) bool { return false }

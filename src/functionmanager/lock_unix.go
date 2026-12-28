//go:build darwin || freebsd || linux

package functionmanager

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// lockFile takes an exclusive flock, which lasts until the file is closed or the process ends.
func lockFile(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // the path is built from a validated name
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil { //nolint:gosec // a file descriptor fits in an int
		if errors.Is(err, unix.EWOULDBLOCK) {
			err = errLockHeld
		}
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

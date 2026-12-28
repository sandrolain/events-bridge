//go:build darwin || freebsd || linux

package functionmanager

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// lockFile takes an exclusive flock, which lasts until unlockFile or the end of the process.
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

// unlockFile releases the lock and closes the file. Closing alone is not enough: a child process that
// is being started shares the open file, and with it the lock, for a moment.
func unlockFile(file *os.File) error {
	return errors.Join(unix.Flock(int(file.Fd()), unix.LOCK_UN), file.Close()) //nolint:gosec // a file descriptor fits in an int
}

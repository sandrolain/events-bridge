//go:build !darwin && !freebsd && !linux

package functionmanager

import (
	"errors"
	"os"
)

func lockFile(string) (*os.File, error) {
	return nil, errors.New("function management is not supported on this platform")
}

func unlockFile(file *os.File) error { return file.Close() }

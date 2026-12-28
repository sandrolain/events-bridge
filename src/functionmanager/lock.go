package functionmanager

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// managerDirName cannot clash with a function, because a function name cannot start with a dot.
const (
	managerDirName = ".manager"
	lockFileName   = "lock"
)

var errLockHeld = errors.New("lock is held")

// DataDir returns the directory, below the socket directory, that holds the data of the managers.
func DataDir(socketDir string) string { return filepath.Join(socketDir, managerDirName) }

// Lock is the exclusive right to manage one function below one socket directory.
type Lock struct {
	dir     string
	file    *os.File
	once    sync.Once
	release error
}

// AcquireLock creates the private directory of a function manager and locks it. It does not wait: a
// lock held by this or another process is an error.
func AcquireLock(socketDir, name string) (*Lock, error) {
	if !filepath.IsAbs(socketDir) || filepath.Clean(socketDir) != socketDir {
		return nil, fmt.Errorf("socket directory must be absolute and clean: %q", socketDir)
	}
	if err := ValidateName(name); err != nil {
		return nil, err
	}
	dir := filepath.Join(DataDir(socketDir), name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create manager directory of function %q: %w", name, err)
	}
	file, err := lockFile(filepath.Join(dir, lockFileName))
	if errors.Is(err, errLockHeld) {
		return nil, fmt.Errorf("function %q is already managed below %q: function names must be unique, and only one manager can run: "+
			"stop the other built-in bridge or function-manager, or set %s=%s for the bridge: %w",
			name, socketDir, ModeVariable, ExternalMode, errLockHeld)
	}
	if err != nil {
		return nil, fmt.Errorf("lock function %q: %w", name, err)
	}
	return &Lock{dir: dir, file: file}, nil
}

// Release gives up the lock. It is safe to call more than once.
func (l *Lock) Release() error {
	l.once.Do(func() { l.release = unlockFile(l.file) })
	return l.release
}

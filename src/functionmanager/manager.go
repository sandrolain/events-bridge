package functionmanager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
)

const (
	defaultRemovalMargin = time.Second
	stopGrace            = 2 * time.Second
	removalTimeout       = 15 * time.Second
	closeTimeout         = 20 * time.Second // below the close timeout of a supervised pipeline
)

// ManagerConfig holds what the manager of one function needs. The manager owns Source and Lock, and
// releases both when it stops.
type ManagerConfig struct {
	Function     Function
	Source       connectors.BuildSource
	Lock         *Lock
	PollInterval time.Duration
	CallTimeout  time.Duration // an old version runs this long after it was replaced
	Engine       Engine
	Logger       *slog.Logger
	Faults       *connectors.FaultGuard

	removalMargin time.Duration
}

// Manager deploys the revisions of one function source and replaces the running version.
type Manager struct {
	cfg    ManagerConfig
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	// Owned by the run goroutine.
	active   *Version
	rejected string
	finished bool // a source without revisions is deployed once

	removals sync.WaitGroup
	errMu    sync.Mutex
	errs     []error // errors of the shutdown
}

// StartManager starts to deploy the function in the background.
func StartManager(cfg ManagerConfig) *Manager {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Faults == nil {
		cfg.Faults = new(connectors.FaultGuard)
	}
	if cfg.removalMargin == 0 {
		cfg.removalMargin = defaultRemovalMargin
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{cfg: cfg, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go m.run()
	return m
}

// Close cancels a running deployment, removes the containers of this manager and releases the source
// and the lock. It is safe to call more than once. A manager that does not stop in time keeps its
// lock until it has stopped.
func (m *Manager) Close() error {
	m.cancel()
	timer := time.NewTimer(closeTimeout)
	defer timer.Stop()
	select {
	case <-m.done:
	case <-timer.C:
		return fmt.Errorf("manager of function %q did not stop within %s", m.cfg.Function.Name, closeTimeout)
	}
	m.errMu.Lock()
	defer m.errMu.Unlock()
	return errors.Join(m.errs...)
}

func (m *Manager) run() {
	defer close(m.done)
	defer m.cfg.Faults.Recover("function manager")
	defer m.shutdown()
	ticker := time.NewTicker(m.cfg.PollInterval)
	defer ticker.Stop()
	for {
		// A revision can arrive during a deployment, so check again after each one.
		for m.ctx.Err() == nil && m.deploy() {
		}
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// deploy brings the function to the current revision of its source. It reports whether it deployed
// or rejected a revision.
func (m *Manager) deploy() bool {
	if m.finished {
		return false
	}
	provider, watched := m.cfg.Source.(connectors.RevisionProvider)
	if watched {
		ctx, cancel := context.WithTimeout(m.ctx, m.cfg.Function.BuildTimeout)
		revision, err := provider.Revision(ctx)
		cancel()
		if err != nil {
			m.retryLater("check function source", err)
			return false
		}
		if m.handled(revision) {
			return false
		}
	}

	directory, err := os.MkdirTemp(m.cfg.Lock.dir, "snapshot-")
	if err != nil {
		m.retryLater("create function snapshot directory", err)
		return false
	}
	defer func() {
		if err := os.RemoveAll(directory); err != nil {
			m.cfg.Logger.Warn("remove function source snapshot", "error", err)
		}
	}()
	snapshot, err := m.snapshot(directory)
	if err != nil {
		m.retryLater("acquire function source", err)
		return false
	}
	if m.handled(snapshot.Revision) {
		m.finished = !watched
		return false
	}

	var version Version
	image, err := BuildVersion(m.ctx, m.cfg.Engine, m.cfg.Function, snapshot)
	if err == nil {
		version, err = StartVersion(m.ctx, m.cfg.Engine, m.cfg.Function, image, snapshot.Revision)
	}
	if err != nil {
		return m.fail(snapshot.Revision, watched, err)
	}
	if err := m.activate(version); err != nil {
		m.remove(version)
		m.retryLater("activate function version", err)
		return false
	}
	m.finished = !watched
	return true
}

func (m *Manager) snapshot(directory string) (connectors.BuildSnapshot, error) {
	ctx, cancel := context.WithTimeout(m.ctx, m.cfg.Function.BuildTimeout)
	defer cancel()
	snapshot, err := m.cfg.Source.Snapshot(ctx, directory)
	if err != nil {
		return snapshot, err
	}
	if snapshot.Revision == "" || filepath.Clean(snapshot.Directory) != directory {
		return snapshot, errors.New("build source returned an invalid revision or directory")
	}
	return snapshot, nil
}

func (m *Manager) handled(revision string) bool {
	return m.active != nil && revision == m.active.Revision || m.rejected != "" && revision == m.rejected
}

// fail rejects a revision that did not build or start. When the engine does not answer, the revision
// is not at fault and is tried again at the next poll.
func (m *Manager) fail(revision string, watched bool, cause error) bool {
	if m.ctx.Err() != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	if err := m.cfg.Engine.Ping(ctx); err != nil {
		m.retryLater("reach the container engine", errors.Join(cause, err))
		return false
	}
	m.rejected = revision
	m.finished = !watched
	m.cfg.Logger.Error("function revision rejected; the active version does not change", "revision", revision, "error", cause)
	return true
}

func (m *Manager) retryLater(operation string, err error) {
	if m.ctx.Err() == nil {
		m.cfg.Logger.Warn("function deployment failed; retrying at the next poll", "operation", operation, "error", err)
	}
}

// activate points the link of the function to version and retires the version it replaces.
func (m *Manager) activate(version Version) error {
	link := m.activeLink()
	temporary := filepath.Join(filepath.Dir(link), ".active-"+version.ID)
	if err := os.Symlink(linkTarget(version), temporary); err != nil {
		return fmt.Errorf("create function link: %w", err)
	}
	if err := os.Rename(temporary, link); err != nil {
		return errors.Join(fmt.Errorf("replace function link: %w", err), os.Remove(temporary))
	}
	old := m.active
	m.active, m.rejected = &version, ""
	m.cfg.Logger.Info("function version active", "revision", version.Revision, "version", version.ID, "container", version.Container)
	if old != nil {
		// A call that reached the old version can run for the whole call timeout.
		m.retire(*old, m.cfg.CallTimeout+m.cfg.removalMargin)
	}
	return nil
}

func (m *Manager) activeLink() string {
	return filepath.Join(m.cfg.Function.SocketDir, m.cfg.Function.Name, "active")
}

func linkTarget(version Version) string { return version.ID + "/f.sock" }

// retire removes version after delay, or at once when the manager stops.
func (m *Manager) retire(version Version, delay time.Duration) {
	m.removals.Add(1)
	go func() {
		defer m.removals.Done()
		defer m.cfg.Faults.Recover("function version removal")
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-m.ctx.Done():
		case <-timer.C:
		}
		m.remove(version)
	}()
}

// remove stops and deletes the container and the socket directory of a version. It also runs while
// the manager stops, so it does not use the context of the manager.
func (m *Manager) remove(version Version) {
	ctx, cancel := context.WithTimeout(context.Background(), removalTimeout)
	defer cancel()
	if err := m.cfg.Engine.Stop(ctx, version.Container, stopGrace); err != nil && !isMissingContainer(err) {
		m.cfg.Logger.Warn("stop function container", "container", version.Container, "error", err)
	}
	err := errors.Join(m.cfg.Engine.Remove(ctx, version.Container), os.RemoveAll(filepath.Dir(version.Socket)))
	if err != nil {
		err = fmt.Errorf("remove function version %s: %w", version.ID, err)
		m.cfg.Logger.Error("remove function version", "container", version.Container, "error", err)
		m.addError(err)
	}
}

func (m *Manager) addError(err error) {
	m.errMu.Lock()
	defer m.errMu.Unlock()
	if m.ctx.Err() != nil {
		m.errs = append(m.errs, err)
	}
}

func (m *Manager) shutdown() {
	m.cancel()
	if m.active != nil {
		// Remove the link only while it leads to a version of this manager.
		if target, err := os.Readlink(m.activeLink()); err == nil && target == linkTarget(*m.active) {
			if err := os.Remove(m.activeLink()); err != nil {
				m.addError(fmt.Errorf("remove function link: %w", err))
			}
		}
		m.retire(*m.active, 0)
	}
	m.removals.Wait()
	if err := m.cfg.Source.Close(); err != nil {
		m.addError(fmt.Errorf("close build source: %w", err))
	}
	if err := m.cfg.Lock.Release(); err != nil {
		m.addError(fmt.Errorf("release function lock: %w", err))
	}
}

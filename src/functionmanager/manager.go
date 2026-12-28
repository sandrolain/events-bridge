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

// A function is managed by the process of its runner, unless ModeVariable is ExternalMode: then
// runners only call it, and a function-manager process manages it.
const (
	ModeVariable = "EB_FUNCTION_MANAGER"
	ExternalMode = "external"
)

const (
	defaultRemovalMargin = time.Second
	defaultProbeInterval = 2 * time.Second
	defaultStableAfter   = time.Minute // a version that runs this long ends the delay of its restarts
	defaultRestartDelay  = time.Second
	maxRestartDelay      = time.Minute
	defaultSweepDelay    = time.Minute
	stopGrace            = 2 * time.Second
	removalTimeout       = 15 * time.Second
	closeTimeout         = 20 * time.Second // below the close timeout of a supervised pipeline
)

// A build can fail for a reason outside the revision, so a rejected revision is tried again.
var defaultRetryDelays = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}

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
	// KeepRunning makes Close leave the active and the waiting versions, so that a bridge in another
	// process can call them until the next manager adopts them.
	KeepRunning bool

	removalMargin, probeInterval, stableAfter, restartDelay, sweepDelay time.Duration
	retryDelays                                                         []time.Duration
}

func (cfg *ManagerConfig) setDefaults() {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Faults == nil {
		cfg.Faults = new(connectors.FaultGuard)
	}
	for _, value := range []struct {
		field    *time.Duration
		fallback time.Duration
	}{
		{&cfg.removalMargin, defaultRemovalMargin},
		{&cfg.probeInterval, defaultProbeInterval},
		{&cfg.stableAfter, defaultStableAfter},
		{&cfg.restartDelay, defaultRestartDelay},
		{&cfg.sweepDelay, defaultSweepDelay},
	} {
		if *value.field == 0 {
			*value.field = value.fallback
		}
	}
	if cfg.retryDelays == nil {
		cfg.retryDelays = defaultRetryDelays
	}
}

// Manager keeps one function running: it recovers what an earlier manager left, deploys the revisions
// of the source, replaces the running version and restarts it when it stops.
//
// The run goroutine alone owns the state. Deployments and restarts run in workers that send their
// result back, at most one of each at a time.
type Manager struct {
	cfg    ManagerConfig
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	deployed  chan deployment
	restarted chan restart
	gone      chan string // containers that were retired and are now removed

	// Owned by the run goroutine.
	recovered bool
	active    *Version
	activated time.Time
	stale     bool // the active version has to be replaced even without a new revision
	finished  bool // a source without revisions is deployed once
	saved     state
	rejected  rejection
	waiting   map[string]string // images of the retired containers, by container

	deploying   bool
	pollDue     bool
	cleanupDue  bool
	pending     *imageStart // a start from an existing image, before the next poll
	retryTimer  *time.Timer
	restarting  bool
	restarts    int       // restarts since the version was last stable
	downSince   time.Time // zero while the active version answers
	unreachable bool      // the engine did not answer the last restart attempt

	sweepLock *os.File       // held until the manager stops, so that one manager sweeps
	tasks     sync.WaitGroup // removals and the sweep
	errMu     sync.Mutex
	errs      []error // errors of the shutdown
}

// StartManager starts to manage the function in the background.
func StartManager(cfg ManagerConfig) *Manager {
	cfg.setDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg: cfg, ctx: ctx, cancel: cancel, done: make(chan struct{}),
		deployed: make(chan deployment, 1), restarted: make(chan restart, 1), gone: make(chan string),
		waiting: make(map[string]string),
	}
	go m.run()
	return m
}

// Close cancels the running work, removes the containers of this manager unless KeepRunning is set,
// and releases the source and the lock. The images stay, so the next start needs no build. It is safe
// to call more than once. A manager that does not stop in time keeps its lock until it has stopped.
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
	m.startSweep()
	poll := time.NewTicker(m.cfg.PollInterval)
	defer poll.Stop()
	probe := time.NewTimer(m.cfg.probeInterval)
	defer probe.Stop()
	m.retryTimer = time.NewTimer(time.Hour)
	m.retryTimer.Stop()
	defer m.retryTimer.Stop()

	m.tryRecover()
	for m.ctx.Err() == nil {
		m.dispatch()
		select {
		case <-m.ctx.Done():
			return
		case <-poll.C:
			m.tryRecover()
			m.pollDue = true
		case <-m.retryTimer.C:
			m.pollDue = true
		case result := <-m.deployed:
			if !result.completed {
				m.deploying = false
				return // the worker panicked and the fault is reported
			}
			m.finishDeployment(result)
		case result := <-m.restarted:
			if !result.completed {
				m.restarting = false
				return
			}
			m.finishRestart(result)
		case container := <-m.gone:
			// The image of a removed container is free now.
			delete(m.waiting, container)
			m.cleanupDue = true
		case <-probe.C:
			probe.Reset(m.probe())
		}
	}
}

// activate points the link of the function to version and retires the version it replaces after delay.
// dockerfile is the option that the image of version was built with.
func (m *Manager) activate(version Version, delay time.Duration, dockerfile string) error {
	link := m.activeLink()
	temporary := filepath.Join(filepath.Dir(link), ".active-"+version.ID)
	if err := os.Symlink(linkTarget(version), temporary); err != nil {
		return fmt.Errorf("create function link: %w", err)
	}
	if err := os.Rename(temporary, link); err != nil {
		return errors.Join(fmt.Errorf("replace function link: %w", err), os.Remove(temporary))
	}
	old := m.active
	m.adopt(version, dockerfile)
	m.cfg.Logger.Info("function version active", "revision", version.Revision, "version", version.ID, "container", version.Container)
	if old != nil {
		m.retire(*old, delay)
	}
	return nil
}

// adopt records version as the active one.
func (m *Manager) adopt(version Version, dockerfile string) {
	m.active, m.activated, m.downSince = &version, time.Now(), time.Time{}
	m.cleanupDue = true
	next := state{Revision: version.Revision, Image: version.Image, PreviousImage: m.saved.PreviousImage, Dockerfile: dockerfile}
	if m.saved.Image != "" && m.saved.Image != version.Image {
		next.PreviousImage = m.saved.Image
	}
	m.saved = next
	if err := writeState(m.cfg.Lock.dir, next); err != nil {
		m.cfg.Logger.Warn("save function state", "error", err)
	}
}

// replaceDelay is how long a running version is kept: a call that reached it can run that long.
func (m *Manager) replaceDelay() time.Duration { return m.cfg.CallTimeout + m.cfg.removalMargin }

func (m *Manager) activeLink() string {
	return filepath.Join(m.cfg.Function.SocketDir, m.cfg.Function.Name, "active")
}

func linkTarget(version Version) string { return version.ID + "/f.sock" }

func (m *Manager) addError(err error) {
	m.errMu.Lock()
	defer m.errMu.Unlock()
	if m.ctx.Err() != nil {
		m.errs = append(m.errs, err)
	}
}

func (m *Manager) shutdown() {
	m.cancel()
	// The workers end soon after the cancellation; a version that they still return is removed.
	if m.deploying {
		if result := <-m.deployed; result.version != nil {
			m.remove(*result.version)
		}
	}
	if m.restarting {
		if result := <-m.restarted; result.version != nil {
			m.remove(*result.version)
		}
	}
	if m.active != nil && !m.cfg.KeepRunning {
		// Remove the link only while it leads to a version of this manager.
		if target, err := os.Readlink(m.activeLink()); err == nil && target == linkTarget(*m.active) {
			if err := os.Remove(m.activeLink()); err != nil {
				m.addError(fmt.Errorf("remove function link: %w", err))
			}
		}
		m.remove(*m.active)
	}
	m.tasks.Wait()
	if err := m.cfg.Source.Close(); err != nil {
		m.addError(fmt.Errorf("close build source: %w", err))
	}
	if m.sweepLock != nil {
		if err := unlockFile(m.sweepLock); err != nil {
			m.addError(fmt.Errorf("release sweep lock: %w", err))
		}
	}
	if err := m.cfg.Lock.Release(); err != nil {
		m.addError(fmt.Errorf("release function lock: %w", err))
	}
}

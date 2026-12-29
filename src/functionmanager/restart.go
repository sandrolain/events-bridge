package functionmanager

import (
	"context"
	"errors"
	"net"
	"syscall"
	"time"
)

const probeTimeout = 200 * time.Millisecond

// restart is the result of the restart worker.
type restart struct {
	completed bool // false when the worker panicked
	old       Version
	version   *Version
	running   bool  // the old container runs: nothing was done, or it is replaced while it runs
	missing   bool  // the image of the old version does not exist
	engine    bool  // err comes from the engine, not from the function
	err       error // why nothing was started
}

// socketAlive connects to a function socket. A full backlog or a slow accept still means alive.
func socketAlive(path string) bool {
	conn, err := net.DialTimeout("unix", path, probeTimeout)
	if err == nil {
		_ = conn.Close() //nolint:errcheck // nothing was sent
		return true
	}
	var netErr net.Error
	return errors.Is(err, syscall.EAGAIN) || errors.As(err, &netErr) && netErr.Timeout()
}

// probe checks the active version and starts a restart when it stopped. It returns when to check again.
func (m *Manager) probe() time.Duration {
	interval := m.cfg.probeInterval
	if !m.recovered || m.active == nil {
		return interval
	}
	if socketAlive(m.active.Socket) {
		m.downSince, m.unreachable = time.Time{}, false
		return interval
	}
	// A version without an image is deployed from the source again, not restarted.
	if m.restarting || m.saved.Image == "" {
		return interval
	}
	if m.downSince.IsZero() {
		m.downSince = time.Now()
		if m.downSince.Sub(m.activated) >= m.cfg.stableAfter {
			m.restarts = 0
		}
	}
	if wait := time.Until(m.downSince.Add(m.restartWait())); wait > 0 {
		return min(wait, interval)
	}
	old, stuck := *m.active, time.Since(m.downSince) >= m.cfg.Function.ReadyTimeout
	m.restarting = true
	go func() {
		var result restart
		defer func() { m.restarted <- result }()
		defer m.cfg.Faults.Recover("function restart")
		result = m.restartVersion(old, stuck)
		result.completed = true
	}()
	return interval
}

// restartWait is the delay before the next restart: none for the first, then doubling up to a minute.
func (m *Manager) restartWait() time.Duration {
	if m.restarts == 0 {
		return 0
	}
	delay := m.cfg.restartDelay
	for i := 1; i < m.restarts && delay < maxRestartDelay; i++ {
		delay *= 2
	}
	return min(delay, maxRestartDelay)
}

// restartVersion starts the image of a version that stopped. It runs in the worker. A running
// container is replaced only when it is stuck: its socket refused connections for too long.
func (m *Manager) restartVersion(old Version, stuck bool) restart {
	result := restart{old: old}
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	container, err := m.cfg.Engine.Inspect(ctx, old.Container)
	missing := errors.Is(err, ErrNotFound)
	if err != nil && !missing {
		result.err, result.engine = err, true
		return result
	}
	result.running = container.Running
	if container.Running && !stuck {
		return result
	}
	m.logStopped(old, container, missing)
	if _, err := m.cfg.Engine.ImageLabels(ctx, old.Image); errors.Is(err, ErrImageNotFound) {
		result.missing = true
		return result
	}
	version, err := StartVersion(m.ctx, m.cfg.Engine, m.cfg.Function, old.Image, old.Revision)
	if err != nil {
		result.err, result.engine = err, m.ping() != nil
		return result
	}
	result.version = &version
	return result
}

func (m *Manager) logStopped(old Version, container Container, missing bool) {
	log := m.cfg.Logger.With("revision", old.Revision, "container", old.Container)
	switch {
	case missing:
		log.Warn("function container is missing; starting it again")
		return
	case container.Running:
		log.Warn("function refuses connections; starting it again")
	default:
		log.Warn("function stopped; starting it again", "exitCode", container.ExitCode)
	}
	// The output of a container with another configuration can hold values that are not known here.
	if container.Labels[configLabel] == configDigest(m.cfg.Function) {
		log.Warn("last function log lines", "output", lastLogs(m.cfg.Engine, old.Container, m.cfg.Function.Env))
	}
}

func (m *Manager) finishRestart(result restart) {
	m.restarting = false
	// A deployment can replace the version while it is restarted.
	if m.ctx.Err() != nil || m.active == nil || m.active.ID != result.old.ID {
		if result.version != nil {
			m.retire(*result.version, 0)
		}
		return
	}
	switch {
	case result.engine:
		if !m.unreachable {
			m.cfg.Logger.Warn("function restart failed; the container engine does not answer", "error", result.err)
		}
		m.unreachable = true
		return
	case result.missing:
		m.cfg.Logger.Warn("function image is missing; deploying from the source again", "image", result.old.Image)
		m.saved.Image = ""
		m.stale, m.finished, m.pollDue = true, false, true
	case result.version != nil:
		delay := time.Duration(0)
		if result.running {
			delay = m.replaceDelay()
		}
		m.restarts++
		if err := m.activate(*result.version, delay, m.saved.Dockerfile); err != nil {
			m.retire(*result.version, 0)
			m.cfg.Logger.Warn("function restart failed", "error", err)
			m.downSince = time.Now()
		}
	case result.err != nil:
		m.restarts++
		m.downSince = time.Now()
		m.cfg.Logger.Warn("function restart failed", "retryIn", m.restartWait(), "error", result.err)
	}
	m.unreachable = false
}

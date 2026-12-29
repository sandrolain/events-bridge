package functionmanager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
)

// imageStart is a version to start from an image that exists, without asking the source.
type imageStart struct{ image, revision string }

// deployment is the result of the deployment worker.
type deployment struct {
	completed bool // false when the worker panicked
	cleanup   bool // the worker removed images and deployed nothing
	fromImage bool
	revision  string
	version   *Version
	handled   bool  // the revision needs no deployment
	rejected  bool  // the revision is at fault: err did not come from the engine or the source
	missing   bool  // the image of a start does not exist
	err       error // why nothing was deployed
}

// rejection is the last revision that did not build or start.
type rejection struct {
	revision string
	failures int
	retryAt  time.Time // zero when there are no more attempts
}

// pending reports that the rejected revision must not be tried now.
func (r rejection) pending() bool {
	return r.revision != "" && (r.retryAt.IsZero() || time.Now().Before(r.retryAt))
}

// dispatch starts the next deployment work when none is running. Image cleanup takes the same place,
// so that it can never remove the image that a deployment has just built.
func (m *Manager) dispatch() {
	if !m.recovered || m.deploying {
		return
	}
	_, watched := m.cfg.Source.(connectors.RevisionProvider)
	var work func() deployment
	switch {
	case m.pending != nil:
		start := *m.pending
		m.pending = nil
		work = func() deployment { return m.startImage(start) }
	case m.cleanupDue:
		m.cleanupDue = false
		keep := m.keptImages()
		work = func() deployment {
			m.cleanImages(keep)
			return deployment{cleanup: true}
		}
	case m.pollDue:
		m.pollDue = false
		if m.finished || !watched && m.rejected.pending() {
			return
		}
		handled := m.handledRevisions()
		work = func() deployment { return m.deployRevision(handled) }
	default:
		return
	}
	m.deploying = true
	go func() {
		var result deployment
		defer func() { m.deployed <- result }()
		defer m.cfg.Faults.Recover("function deployment")
		result = work()
		result.completed = true
	}()
}

// handledRevisions returns a test for the revisions that need no deployment now.
func (m *Manager) handledRevisions() func(string) bool {
	active, rejected := "", ""
	if m.active != nil && !m.stale {
		active = m.active.Revision
	}
	if m.rejected.pending() {
		rejected = m.rejected.revision
	}
	return func(revision string) bool {
		return active != "" && revision == active || rejected != "" && revision == rejected
	}
}

// deployRevision builds and starts the current revision of the source. It runs in the worker.
func (m *Manager) deployRevision(handled func(string) bool) deployment {
	if provider, watched := m.cfg.Source.(connectors.RevisionProvider); watched {
		ctx, cancel := context.WithTimeout(m.ctx, m.cfg.Function.BuildTimeout)
		revision, err := provider.Revision(ctx)
		cancel()
		if err != nil {
			return deployment{err: errors.Join(errors.New("check function source"), err)}
		}
		if handled(revision) {
			return deployment{handled: true, revision: revision}
		}
	}

	directory, err := os.MkdirTemp(m.cfg.Lock.dir, "snapshot-")
	if err != nil {
		return deployment{err: errors.Join(errors.New("create function snapshot directory"), err)}
	}
	defer func() {
		if err := os.RemoveAll(directory); err != nil {
			m.cfg.Logger.Warn("remove function source snapshot", "error", err)
		}
	}()
	snapshot, err := m.snapshot(directory)
	if err != nil {
		return deployment{err: errors.Join(errors.New("acquire function source"), err)}
	}
	if handled(snapshot.Revision) {
		return deployment{handled: true, revision: snapshot.Revision}
	}

	image, err := BuildVersion(m.ctx, m.cfg.Engine, m.cfg.Function, snapshot)
	if err != nil {
		return m.failed(snapshot.Revision, err)
	}
	version, err := StartVersion(m.ctx, m.cfg.Engine, m.cfg.Function, image, snapshot.Revision)
	if err != nil {
		return m.failed(snapshot.Revision, err)
	}
	return deployment{version: &version, revision: snapshot.Revision}
}

// startImage starts a version from an image that exists. It runs in the worker.
func (m *Manager) startImage(start imageStart) deployment {
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	result := deployment{fromImage: true, revision: start.revision}
	if _, err := m.cfg.Engine.ImageLabels(ctx, start.image); errors.Is(err, ErrImageNotFound) {
		result.missing = true
		return result
	}
	version, err := StartVersion(m.ctx, m.cfg.Engine, m.cfg.Function, start.image, start.revision)
	if err != nil {
		result = m.failed(start.revision, err)
		result.fromImage = true
		return result
	}
	result.version = &version
	return result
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

// failed classifies a revision that did not build or start. When the engine does not answer, the
// revision is not at fault.
func (m *Manager) failed(revision string, cause error) deployment {
	if err := m.ping(); err != nil {
		return deployment{revision: revision, err: errors.Join(errors.New("reach the container engine"), cause, err)}
	}
	return deployment{revision: revision, err: cause, rejected: true}
}

func (m *Manager) ping() error {
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	return m.cfg.Engine.Ping(ctx)
}

func (m *Manager) finishDeployment(result deployment) {
	m.deploying = false
	if result.cleanup {
		return
	}
	_, watched := m.cfg.Source.(connectors.RevisionProvider)
	// After a start from an image the source is asked as usual.
	once := !watched && !result.fromImage
	switch {
	case m.ctx.Err() != nil:
		if result.version != nil {
			m.remove(*result.version)
		}
		return
	case result.version != nil:
		dockerfile := m.cfg.Function.Dockerfile
		if result.fromImage && m.saved.Dockerfile != "" {
			dockerfile = m.saved.Dockerfile
		}
		if err := m.activate(*result.version, m.replaceDelay(), dockerfile); err != nil {
			m.retire(*result.version, 0)
			m.retryLater(err)
			return
		}
		m.stale, m.restarts = false, 0
		if !result.fromImage || m.rejected.revision == result.revision {
			m.rejected = rejection{}
		}
		m.finished = once
	case result.missing:
		m.stale = m.active != nil
	case result.handled:
		m.finished = once
		// The source went back to the active revision. A stale version has to be replaced even so, and
		// then the rejection is about its replacement.
		if m.active != nil && !m.stale && result.revision == m.active.Revision {
			m.rejected = rejection{}
		}
		return
	case result.rejected:
		m.reject(result.revision, result.err)
		m.finished = once && m.rejected.retryAt.IsZero()
	default:
		m.retryLater(result.err)
		return
	}
	// A revision can arrive during a deployment, so check again after each one.
	m.pollDue = true
}

// reject records a revision that is at fault and schedules the next attempt.
func (m *Manager) reject(revision string, cause error) {
	if m.rejected.revision != revision {
		m.rejected = rejection{revision: revision}
	}
	m.rejected.failures++
	m.rejected.retryAt = time.Time{}
	var delay time.Duration
	if m.rejected.failures <= len(m.cfg.retryDelays) {
		delay = m.cfg.retryDelays[m.rejected.failures-1]
		m.rejected.retryAt = time.Now().Add(delay)
		m.retryTimer.Reset(delay)
	}
	if m.rejected.failures == 1 {
		m.cfg.Logger.Error("function revision rejected; the active version does not change", "revision", revision, "retryIn", delay, "error", cause)
		return
	}
	summary, _, _ := strings.Cut(cause.Error(), "\n")
	if delay == 0 {
		m.cfg.Logger.Warn("function revision failed again; no more attempts until the revision changes",
			"revision", revision, "attempt", m.rejected.failures, "error", summary)
		return
	}
	m.cfg.Logger.Warn("function revision failed again", "revision", revision, "attempt", m.rejected.failures, "retryIn", delay, "error", summary)
}

func (m *Manager) retryLater(err error) {
	if m.ctx.Err() == nil {
		m.cfg.Logger.Warn("function deployment failed; retrying at the next poll", "error", err)
	}
}

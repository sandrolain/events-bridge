package functionmanager

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const sweepLockFile = ".sweep" // a function name cannot start with a dot

// retire removes version after delay, or at once when the manager stops. A version with a delay can
// still answer a call, so a manager with KeepRunning leaves it to the next one. A version without a
// delay never was active or runs no more.
func (m *Manager) retire(version Version, delay time.Duration) {
	m.waiting[version.Container] = version.Image
	m.tasks.Add(1)
	go func() {
		defer m.tasks.Done()
		defer m.cfg.Faults.Recover("function version removal")
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-m.ctx.Done():
			if m.cfg.KeepRunning && delay > 0 {
				return
			}
		case <-timer.C:
		}
		m.remove(version)
		select {
		case m.gone <- version.Container:
		case <-m.ctx.Done():
		}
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

// keptImages are the images of the saved, active, previous, waiting and next version.
func (m *Manager) keptImages() map[string]bool {
	keep := map[string]bool{m.saved.Image: true, m.saved.PreviousImage: true}
	if m.active != nil {
		keep[m.active.Image] = true
	}
	if m.pending != nil {
		keep[m.pending.image] = true
	}
	for _, image := range m.waiting {
		keep[image] = true
	}
	return keep
}

// cleanImages removes the other images of this function. It runs in the deployment worker.
func (m *Manager) cleanImages(keep map[string]bool) {
	fn := m.cfg.Function
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	images, err := m.cfg.Engine.Images(ctx, map[string]string{ownerLabel: fn.Owner, nameLabel: fn.Name})
	if err != nil {
		m.cfg.Logger.Warn("list function images", "error", err)
		return
	}
	for _, image := range images {
		for _, reference := range unused(image, imageRepository(fn.Owner, fn.Name), keep) {
			if err := m.cfg.Engine.RemoveImage(ctx, reference); err != nil {
				m.cfg.Logger.Warn("remove function image", "image", reference, "error", err)
			}
		}
	}
}

// unused returns the references that remove an image: its own tags below repository, or its ID when it
// has no tag. An image with a kept tag stays.
func unused(image Image, repository string, keep map[string]bool) []string {
	if len(image.Tags) == 0 {
		return []string{image.ID}
	}
	var own []string
	for _, tag := range image.Tags {
		if keep[tag] {
			return nil
		}
		if strings.HasPrefix(tag, repository) {
			own = append(own, tag)
		}
	}
	return own
}

// startSweep removes, once, what is left of functions that are no longer configured. One manager of
// the instance does it.
func (m *Manager) startSweep() {
	m.tasks.Add(1)
	go func() {
		defer m.tasks.Done()
		defer m.cfg.Faults.Recover("function sweep")
		timer := time.NewTimer(m.cfg.sweepDelay)
		defer timer.Stop()
		select {
		case <-m.ctx.Done():
			return
		case <-timer.C:
		}
		lock, err := lockFile(filepath.Join(DataDir(m.cfg.Function.SocketDir), sweepLockFile))
		if errors.Is(err, errLockHeld) {
			return
		}
		if err != nil {
			m.cfg.Logger.Warn("lock function sweep", "error", err)
			return
		}
		m.sweepLock = lock // read again only after this goroutine ended
		if err := m.sweep(); err != nil && m.ctx.Err() == nil {
			m.cfg.Logger.Warn("remove unused functions", "error", err)
		}
	}()
}

func (m *Manager) sweep() error {
	fn := m.cfg.Function
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	containers, err := m.cfg.Engine.Containers(ctx, map[string]string{ownerLabel: fn.Owner, volumeLabel: fn.Volume})
	if err != nil {
		return err
	}
	images, err := m.cfg.Engine.Images(ctx, map[string]string{ownerLabel: fn.Owner})
	if err != nil {
		return err
	}
	names := make(map[string]bool)
	for _, container := range containers {
		names[container.Labels[nameLabel]] = true
	}
	for _, image := range images {
		// An image has no volume: only a function that had a manager below this directory is ours.
		name := image.Labels[nameLabel]
		if ValidateName(name) == nil {
			if _, err := os.Stat(filepath.Join(DataDir(fn.SocketDir), name)); err == nil {
				names[name] = true
			}
		}
	}
	var failures []error
	for name := range names {
		if name != fn.Name && ValidateName(name) == nil && m.ctx.Err() == nil {
			failures = append(failures, m.removeFunction(name, containers, images))
		}
	}
	return errors.Join(failures...)
}

// removeFunction removes a function that nobody manages. It holds the lock of the function meanwhile,
// and never waits for it.
func (m *Manager) removeFunction(name string, containers []Container, images []Image) (resultErr error) {
	fn := m.cfg.Function
	lock, err := AcquireLock(fn.SocketDir, name)
	if err != nil {
		if errors.Is(err, errLockHeld) {
			return nil
		}
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, lock.Release()) }()
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	removed := false
	var failures []error
	for _, container := range containers {
		if container.Labels[nameLabel] == name && container.Labels[ownerLabel] == fn.Owner &&
			container.Labels[volumeLabel] == fn.Volume && versionRE.MatchString(container.Labels[versionLabel]) {
			failures = append(failures, m.cfg.Engine.Remove(ctx, container.Name))
			removed = true
		}
	}
	for _, image := range images {
		if image.Labels[nameLabel] != name || image.Labels[ownerLabel] != fn.Owner {
			continue
		}
		for _, reference := range unused(image, imageRepository(fn.Owner, name), nil) {
			if err := m.cfg.Engine.RemoveImage(ctx, reference); err != nil {
				m.cfg.Logger.Warn("remove function image", "image", reference, "error", err)
			}
			removed = true
		}
	}
	failures = append(failures, os.RemoveAll(filepath.Join(fn.SocketDir, name)))
	// The lock file stays: a deleted one would allow two locks.
	entries, err := os.ReadDir(lock.dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		failures = append(failures, err)
	}
	for _, entry := range entries {
		if entry.Name() != lockFileName {
			failures = append(failures, os.RemoveAll(filepath.Join(lock.dir, entry.Name())))
			removed = true
		}
	}
	if removed {
		m.cfg.Logger.Info("removed a function that is no longer configured", "removed", name)
	}
	return errors.Join(failures...)
}

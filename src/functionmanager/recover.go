package functionmanager

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
)

// The generated names. Recovery removes nothing that does not match one of them exactly.
var (
	versionRE  = regexp.MustCompile(`^[0-9a-f]{8}$`)
	linkRE     = regexp.MustCompile(`^([0-9a-f]{8})/f\.sock$`)
	tempLinkRE = regexp.MustCompile(`^\.active-[0-9a-f]{8}$`)
	tempDataRE = regexp.MustCompile(`^(snapshot-|\.state-)[0-9]+$`)
)

// ownLabels selects the containers of this function and of no other instance.
func (m *Manager) ownLabels() map[string]string {
	fn := m.cfg.Function
	return map[string]string{ownerLabel: fn.Owner, nameLabel: fn.Name, volumeLabel: fn.Volume}
}

// tryRecover brings back what an earlier manager left. Nothing is deployed before it succeeded.
func (m *Manager) tryRecover() {
	if m.recovered || m.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(m.ctx, removalTimeout)
	defer cancel()
	containers, err := m.cfg.Engine.Containers(ctx, m.ownLabels())
	if err != nil {
		if m.ctx.Err() == nil {
			m.cfg.Logger.Warn("recover function; retrying at the next poll", "error", err)
		}
		return
	}
	adopted, versions := m.recoverContainers(containers)
	m.removeLeftovers(versions)
	m.restore(adopted)
	m.recovered, m.pollDue = true, true
}

// recoverContainers adopts the running version that the link names, and removes the others. It returns
// the adopted container and the versions that have a container.
func (m *Manager) recoverContainers(containers []Container) (*Container, map[string]bool) {
	linked := ""
	if target, err := os.Readlink(m.activeLink()); err == nil {
		if match := linkRE.FindStringSubmatch(target); match != nil {
			linked = match[1]
		}
	}
	var adopted *Container
	versions := make(map[string]bool)
	for _, container := range containers {
		id := container.Labels[versionLabel]
		if !versionRE.MatchString(id) || !hasLabels(container.Labels, m.ownLabels()) {
			continue
		}
		versions[id] = true
		switch {
		case id == linked && container.Running && socketAlive(m.version(container).Socket):
			adopted = &container
		case container.Running:
			// A separate bridge can still wait for an answer of this version.
			m.retire(m.version(container), m.replaceDelay())
		default:
			m.remove(m.version(container))
		}
	}
	// A link that does not lead to an adopted version leads to nothing that answers.
	if linked != "" && adopted == nil {
		if err := os.Remove(m.activeLink()); err != nil && !errors.Is(err, fs.ErrNotExist) {
			m.cfg.Logger.Warn("remove function link", "error", err)
		}
	}
	return adopted, versions
}

func (m *Manager) version(container Container) Version {
	id := container.Labels[versionLabel]
	return Version{
		ID: id, Container: container.Name, Image: container.Image, Revision: container.Labels[revisionLabel],
		Socket: filepath.Join(m.cfg.Function.SocketDir, m.cfg.Function.Name, id, "f.sock"),
	}
}

func hasLabels(labels, wanted map[string]string) bool {
	for key, value := range wanted {
		if labels[key] != value {
			return false
		}
	}
	return true
}

// removeLeftovers removes what an interrupted manager can leave in the directories of the function.
func (m *Manager) removeLeftovers(versions map[string]bool) {
	directory := filepath.Join(m.cfg.Function.SocketDir, m.cfg.Function.Name)
	m.removeEntries(directory, func(entry fs.DirEntry) bool {
		return entry.IsDir() && versionRE.MatchString(entry.Name()) && !versions[entry.Name()] ||
			entry.Type() == fs.ModeSymlink && tempLinkRE.MatchString(entry.Name())
	})
	m.removeEntries(m.cfg.Lock.dir, func(entry fs.DirEntry) bool { return tempDataRE.MatchString(entry.Name()) })
	if _, err := os.Stat(m.activeLink()); errors.Is(err, fs.ErrNotExist) {
		if err := os.Remove(m.activeLink()); err != nil && !errors.Is(err, fs.ErrNotExist) {
			m.cfg.Logger.Warn("remove function link", "error", err)
		}
	}
}

func (m *Manager) removeEntries(directory string, leftover func(fs.DirEntry) bool) {
	entries, err := os.ReadDir(directory)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		m.cfg.Logger.Warn("read function directory", "error", err)
	}
	for _, entry := range entries {
		if leftover(entry) {
			if err := os.RemoveAll(filepath.Join(directory, entry.Name())); err != nil {
				m.cfg.Logger.Warn("remove function leftover", "error", err)
			}
		}
	}
}

// restore reads the saved state and decides what to start before the source is asked.
func (m *Manager) restore(adopted *Container) {
	fn := m.cfg.Function
	saved, err := readState(m.cfg.Lock.dir, imageRepository(fn.Owner, fn.Name))
	if err != nil {
		m.cfg.Logger.Warn("ignore function state", "error", err)
	}
	m.saved = saved
	// An image that was built with another Dockerfile option has to be built again.
	rebuild := saved.Dockerfile != "" && saved.Dockerfile != fn.Dockerfile
	if adopted == nil {
		if saved.Image != "" && !rebuild {
			m.pending = &imageStart{image: saved.Image, revision: saved.Revision}
		}
		return
	}
	version := m.version(*adopted)
	dockerfile := fn.Dockerfile
	if rebuild {
		dockerfile = saved.Dockerfile
	}
	m.adopt(version, dockerfile)
	m.cfg.Logger.Info("function version adopted", "revision", version.Revision, "version", version.ID, "container", version.Container)
	switch {
	case rebuild:
		m.stale = true
	case adopted.Labels[configLabel] != configDigest(fn):
		// The adopted version answers until the one with the new configuration is ready.
		m.stale = true
		m.pending = &imageStart{image: version.Image, revision: version.Revision}
	}
}

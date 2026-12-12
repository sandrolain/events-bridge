package functionrelease

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const runtimeNode = "node"

type Release struct {
	ID               string
	Directory        string
	Runtime          string
	Executable       string
	EntryPoint       string
	SourceRevision   string
	BuildFingerprint string
}

type manifest struct {
	Runtime          string `json:"runtime"`
	Executable       string `json:"executable"`
	EntryPoint       string `json:"entryPoint,omitempty"`
	SourceRevision   string `json:"sourceRevision"`
	BuildFingerprint string `json:"buildFingerprint"`
}

type Store struct {
	root       string
	releases   string
	mu         sync.RWMutex
	createLink func(string, string) error
}

func OpenStore(root string) (*Store, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, errors.New("release root must be an absolute, clean path")
	}
	if info, err := os.Lstat(root); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("release root must be a directory, not a symlink")
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(root, 0o700); err != nil {
			return nil, fmt.Errorf("create release root: %w", err)
		}
	} else {
		return nil, fmt.Errorf("inspect release root: %w", err)
	}
	releases := filepath.Join(root, "releases")
	if err := os.MkdirAll(releases, 0o755); err != nil { // #nosec G301 -- Caddy reads immutable releases through a read-only mount.
		return nil, fmt.Errorf("create release directory: %w", err)
	}
	return &Store{root: root, releases: releases, createLink: os.Symlink}, nil
}

func (s *Store) Stage() (string, error) {
	return os.MkdirTemp(s.releases, ".candidate-")
}

func (s *Store) Discard(stage string) error {
	if filepath.Dir(stage) != s.releases || !strings.HasPrefix(filepath.Base(stage), ".candidate-") {
		return errors.New("candidate must be staged inside the release directory")
	}
	if err := filepath.WalkDir(stage, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if err := os.Chmod(path, 0o700); err != nil { // #nosec G122,G302 -- candidate tree is produced in the private release directory; cleanup needs owner write/execute.
				return fmt.Errorf("make candidate directory removable: %w", err)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("prepare candidate cleanup: %w", err)
	}
	if err := os.RemoveAll(stage); err != nil {
		return fmt.Errorf("remove failed candidate: %w", err)
	}
	return nil
}

func (s *Store) Current() (Release, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentLocked()
}

func (s *Store) Publish(stage, id, runtime, executable, entryPoint, sourceRevision, buildFingerprint string) (Release, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !validReleaseID(id) {
		return Release{}, errors.New("release id contains unsupported characters")
	}
	if sourceRevision == "" || buildFingerprint == "" {
		return Release{}, errors.New("source revision and build fingerprint are required")
	}
	if filepath.Dir(stage) != s.releases || !strings.HasPrefix(filepath.Base(stage), ".candidate-") {
		return Release{}, errors.New("candidate must be staged inside the release directory")
	}
	if err := validateCandidate(stage, runtime, executable, entryPoint); err != nil {
		return Release{}, err
	}
	manifestData, err := json.Marshal(manifest{
		Runtime: runtime, Executable: executable, EntryPoint: entryPoint,
		SourceRevision: sourceRevision, BuildFingerprint: buildFingerprint,
	})
	if err != nil {
		return Release{}, fmt.Errorf("encode release manifest: %w", err)
	}
	manifestPath := filepath.Join(stage, "release.json")
	if err := os.WriteFile(manifestPath, manifestData, 0o600); err != nil {
		return Release{}, fmt.Errorf("write release manifest: %w", err)
	}
	if err := setReleasePermissions(stage, executable, entryPoint); err != nil {
		return Release{}, err
	}
	destination := filepath.Join(s.releases, id)
	if _, err := os.Lstat(destination); err == nil {
		return Release{}, fmt.Errorf("release %q already exists", id)
	} else if !errors.Is(err, os.ErrNotExist) {
		return Release{}, fmt.Errorf("inspect release destination: %w", err)
	}
	if err := os.Rename(stage, destination); err != nil {
		return Release{}, fmt.Errorf("promote immutable release: %w", err)
	}
	if err := s.activateLocked(id); err != nil {
		return Release{}, err
	}
	return Release{
		ID: id, Directory: destination, Runtime: runtime, Executable: executable, EntryPoint: entryPoint,
		SourceRevision: sourceRevision, BuildFingerprint: buildFingerprint,
	}, nil
}

func (s *Store) Activate(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !validReleaseID(id) {
		return errors.New("release id contains unsupported characters")
	}
	if _, err := loadRelease(s.releases, id); err != nil {
		return err
	}
	return s.activateLocked(id)
}

func (s *Store) currentLocked() (Release, error) {
	active := filepath.Join(s.root, "active")
	target, err := os.Readlink(active)
	if err != nil {
		return Release{}, fmt.Errorf("read active release: %w", err)
	}
	clean := filepath.Clean(target)
	if filepath.IsAbs(clean) || filepath.Dir(clean) != "releases" || !validReleaseID(filepath.Base(clean)) {
		return Release{}, errors.New("active release link points outside the release directory")
	}
	return loadRelease(s.releases, filepath.Base(clean))
}

func (s *Store) activateLocked(id string) error {
	temp := filepath.Join(s.root, ".active-"+id)
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale active release link: %w", err)
	}
	if err := s.createLink(filepath.Join("releases", id), temp); err != nil {
		return fmt.Errorf("prepare active release link: %w", err)
	}
	if err := os.Rename(temp, filepath.Join(s.root, "active")); err != nil {
		removeErr := os.Remove(temp)
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return errors.Join(fmt.Errorf("activate release: %w", err), fmt.Errorf("remove temporary active link: %w", removeErr))
		}
		return fmt.Errorf("activate release: %w", err)
	}
	return nil
}

func loadRelease(root, id string) (Release, error) {
	if !validReleaseID(id) {
		return Release{}, errors.New("invalid release id")
	}
	directory := filepath.Join(root, id)
	info, err := os.Lstat(directory)
	if err != nil {
		return Release{}, fmt.Errorf("inspect release %q: %w", id, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return Release{}, errors.New("release path must be a directory, not a symlink")
	}
	data, err := os.ReadFile(filepath.Join(directory, "release.json")) // #nosec G304 -- id is validated before path construction.
	if err != nil {
		return Release{}, fmt.Errorf("read release manifest: %w", err)
	}
	var saved manifest
	if err := json.Unmarshal(data, &saved); err != nil {
		return Release{}, fmt.Errorf("decode release manifest: %w", err)
	}
	if err := validateCandidate(directory, saved.Runtime, saved.Executable, saved.EntryPoint); err != nil {
		return Release{}, fmt.Errorf("validate release manifest: %w", err)
	}
	return Release{
		ID: id, Directory: directory, Runtime: saved.Runtime, Executable: saved.Executable, EntryPoint: saved.EntryPoint,
		SourceRevision: saved.SourceRevision, BuildFingerprint: saved.BuildFingerprint,
	}, nil
}

func validateCandidate(root, runtime, executable, entryPoint string) error {
	if runtime != "go" && runtime != "typescript" {
		return fmt.Errorf("unsupported release runtime %q", runtime)
	}
	if runtime == "go" {
		if filepath.IsAbs(executable) || !filepath.IsLocal(executable) || entryPoint != "" {
			return errors.New("go release executable must be a relative path and cannot have an entryPoint")
		}
		return requireRegularFile(root, executable, true)
	}
	if executable != runtimeNode || entryPoint == "" {
		return errors.New("TypeScript release requires node and a relative entryPoint")
	}
	if filepath.IsAbs(entryPoint) || !filepath.IsLocal(entryPoint) {
		return errors.New("TypeScript release entryPoint must be a relative path")
	}
	return requireRegularFile(root, entryPoint, false)
}

func requireRegularFile(root, relative string, executable bool) error {
	path := filepath.Join(root, filepath.Clean(relative))
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect release file %q: %w", relative, err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("release file %q must be regular and cannot be a symlink", relative)
	}
	if executable && info.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("release executable %q lacks an execute bit", relative)
	}
	return nil
}

func setReleasePermissions(root, executable, entryPoint string) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("inspect release candidate %q: %w", path, err)
		}
		if entry.Type()&os.ModeSymlink != 0 || (!info.IsDir() && !info.Mode().IsRegular()) {
			return fmt.Errorf("release candidate contains unsupported file %q", path)
		}
		mode := fs.FileMode(0o444)
		if info.IsDir() {
			mode = 0o555
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if relative == executable || relative == entryPoint {
			mode = 0o555
		}
		if err := os.Chmod(path, mode); err != nil { // #nosec G122 -- candidate entries are checked for symlinks before the permission change.
			return fmt.Errorf("set release permissions for %q: %w", relative, err)
		}
		return nil
	})
}

func validReleaseID(id string) bool {
	if id == "" || strings.HasPrefix(id, ".") || id == "." || id == ".." {
		return false
	}
	for _, char := range id {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') && (char < '0' || char > '9') && char != '-' && char != '_' && char != '.' {
			return false
		}
	}
	return true
}

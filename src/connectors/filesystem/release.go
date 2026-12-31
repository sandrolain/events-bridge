package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	releaseNameCommit  = "commit"
	releaseNameContent = "content"

	releasesDir   = "releases"
	currentLink   = "current"
	contentPrefix = "content-"
	// pruningPrefix marks a release that is being deleted, so a partial one is never reused.
	pruningPrefix = ".pruning-"
)

var (
	commitPattern  = regexp.MustCompile(`^[a-f0-9]{40,64}$`)
	releasePattern = regexp.MustCompile(`^(?:[a-f0-9]{40,64}|release-\d{8}T\d{6}\.\d{9}Z|content-[a-f0-9]{64})$`)
)

// treeDigest identifies a directory tree by its relative paths and file contents.
// Entries must be added in a fixed order.
type treeDigest struct{ hash hash.Hash }

func newTreeDigest() *treeDigest { return &treeDigest{hash: sha256.New()} }

func (d *treeDigest) addDirectory(relative string) { d.add('d', relative, nil) }

func (d *treeDigest) addFile(relative string, sum []byte) { d.add('f', relative, sum) }

func (d *treeDigest) add(kind byte, relative string, sum []byte) {
	name := filepath.ToSlash(relative)
	entry := append(make([]byte, 0, 9+len(name)+len(sum)), kind)
	entry = binary.BigEndian.AppendUint64(entry, uint64(len(name)))
	entry = append(entry, name...)
	// A hash never returns a write error.
	_, _ = d.hash.Write(append(entry, sum...))
}

func (d *treeDigest) String() string { return hex.EncodeToString(d.hash.Sum(nil)) }

func (r *FilesystemRunner) treeOptions() treeOptions {
	// A damaged content release would keep a valid name and be reused, so its files are flushed.
	return treeOptions{maxFiles: r.cfg.MaxFiles, maxBytes: r.cfg.MaxBytes, sync: r.cfg.ReleaseName == releaseNameContent}
}

func (r *FilesystemRunner) releaseName(ctx context.Context, metadata map[string]string, source string) (string, error) {
	if r.cfg.ReleaseName == releaseNameContent {
		digest, err := readTree(ctx, source, "", r.treeOptions())
		if err != nil {
			return "", err
		}
		return contentPrefix + digest, nil
	}
	name := metadata["git.import.commit"]
	if name == "" {
		name = metadata["git.commit"]
	}
	if name == "" {
		return "release-" + time.Now().UTC().Format("20060102T150405.000000000Z"), nil
	}
	if !commitPattern.MatchString(name) {
		return "", errors.New("git commit metadata must be a full lowercase Git commit hash")
	}
	return name, nil
}

// releaseExists reports whether a release directory is already stored.
func releaseExists(releases, name string) (bool, error) {
	info, err := os.Lstat(filepath.Join(releases, name))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect existing release: %w", err)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("existing release %q is not a regular directory", name)
	}
	return true, nil
}

// storeRelease copies source into a release directory unless it exists, and returns the release name.
// The name differs from the requested one when the content changed after it was computed.
func (r *FilesystemRunner) storeRelease(ctx context.Context, source, name string) (string, error) {
	releases := filepath.Join(r.cfg.PublishPath, releasesDir)
	// #nosec G301 -- Caddy serves these releases from a read-only volume.
	if err := os.MkdirAll(releases, 0o755); err != nil {
		return "", fmt.Errorf("create releases directory: %w", err)
	}
	if exists, err := releaseExists(releases, name); err != nil || exists {
		return name, err
	}
	stage, err := os.MkdirTemp(releases, ".staging-")
	if err != nil {
		return "", fmt.Errorf("create staging release: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(stage); err != nil {
			slog.Warn("remove release staging directory", "path", stage, "error", err)
		}
	}()
	// #nosec G302 -- Caddy must traverse the active release as a different user.
	if err := os.Chmod(stage, 0o755); err != nil {
		return "", fmt.Errorf("set staging release permissions: %w", err)
	}
	digest, err := readTree(ctx, source, stage, r.treeOptions())
	if err != nil {
		return "", err
	}
	content := r.cfg.ReleaseName == releaseNameContent
	if content {
		name = contentPrefix + digest
		if exists, err := releaseExists(releases, name); err != nil || exists {
			return name, err
		}
		if err := syncDirectories(stage); err != nil {
			return "", fmt.Errorf("flush staging release: %w", err)
		}
	}
	if err := os.Rename(stage, filepath.Join(releases, name)); err != nil {
		return "", fmt.Errorf("activate immutable release directory: %w", err)
	}
	if content {
		if err := syncDirectory(releases); err != nil {
			return "", fmt.Errorf("flush releases directory: %w", err)
		}
	}
	return name, nil
}

func syncDirectories(root string) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		return syncDirectory(path)
	})
}

func syncDirectory(path string) error {
	// #nosec G304 -- The path is inside the configured publication root.
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// activateRelease points the current link at a release and reports whether it moved.
func activateRelease(root, releaseName string) (bool, error) {
	current := filepath.Join(root, currentLink)
	target := filepath.Join(releasesDir, releaseName)
	if active, err := os.Readlink(current); err == nil && active == target {
		return false, nil
	}
	// Retention orders releases by their last activation.
	now := time.Now()
	if err := os.Chtimes(filepath.Join(root, target), now, now); err != nil {
		slog.Warn("record release activation time", "release", releaseName, "error", err)
	}
	tmp, err := os.MkdirTemp(root, ".activate-")
	if err != nil {
		return false, fmt.Errorf("create activation staging directory: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(tmp); err != nil {
			slog.Warn("remove release activation directory", "path", tmp, "error", err)
		}
	}()
	link := filepath.Join(tmp, currentLink)
	if err := os.Symlink(target, link); err != nil {
		return false, fmt.Errorf("create current symlink: %w", err)
	}
	if err := os.Rename(link, current); err != nil {
		return false, fmt.Errorf("atomically activate release: %w", err)
	}
	return true, nil
}

type storedRelease struct {
	name      string
	activated time.Time
}

// pruneReleases deletes the least recently activated releases beyond keep. The active release
// counts and always stays. Entries that this runner did not name are ignored.
func pruneReleases(ctx context.Context, root, active string, keep int) (err error) {
	releases, err := os.OpenRoot(filepath.Join(root, releasesDir))
	if err != nil {
		return fmt.Errorf("open releases directory: %w", err)
	}
	defer func() { err = errors.Join(err, releases.Close()) }()
	entries, err := fs.ReadDir(releases.FS(), ".")
	if err != nil {
		return fmt.Errorf("list releases: %w", err)
	}
	var old []storedRelease
	var failures []error
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name, interrupted := strings.CutPrefix(entry.Name(), pruningPrefix)
		if name == active && !interrupted || !releasePattern.MatchString(name) {
			continue
		}
		if interrupted {
			failures = append(failures, releases.RemoveAll(entry.Name()))
			continue
		}
		info, err := entry.Info()
		if err != nil {
			failures = append(failures, err)
			continue
		}
		old = append(old, storedRelease{name: name, activated: info.ModTime()})
	}
	slices.SortFunc(old, func(a, b storedRelease) int {
		return cmp.Or(b.activated.Compare(a.activated), cmp.Compare(b.name, a.name))
	})
	for _, release := range old[min(keep-1, len(old)):] {
		if ctx.Err() != nil {
			break
		}
		doomed := pruningPrefix + release.name
		if err := releases.Rename(release.name, doomed); err != nil {
			failures = append(failures, err)
			continue
		}
		failures = append(failures, releases.RemoveAll(doomed))
	}
	return errors.Join(failures...)
}

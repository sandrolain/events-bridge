package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	defaultMaxFiles = 10000
	defaultMaxBytes = int64(256 << 20)
)

var commitPattern = regexp.MustCompile(`^[a-f0-9]{40,64}$`)

var destinationLocks sync.Map

type RunnerConfig struct {
	PublishPath string `mapstructure:"publishPath" validate:"required"`
	SourcePath  string `mapstructure:"sourcePath" default:"." validate:"required"`
	MaxFiles    int    `mapstructure:"maxFiles" default:"10000" validate:"gt=0"`
	MaxBytes    int64  `mapstructure:"maxBytes" default:"268435456" validate:"gt=0"`
}

type FilesystemRunner struct {
	cfg *RunnerConfig
}

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if !filepath.IsAbs(cfg.PublishPath) || filepath.Clean(cfg.PublishPath) != cfg.PublishPath {
		return nil, errors.New("publishPath must be an absolute, clean path")
	}
	if cfg.SourcePath == "" {
		cfg.SourcePath = "."
	}
	if cfg.SourcePath != "." && (filepath.IsAbs(cfg.SourcePath) || filepath.Clean(cfg.SourcePath) != cfg.SourcePath || cfg.SourcePath == ".." || strings.HasPrefix(cfg.SourcePath, ".."+string(filepath.Separator))) {
		return nil, errors.New("sourcePath must be a clean path relative to the workspace")
	}
	if cfg.MaxFiles <= 0 {
		cfg.MaxFiles = defaultMaxFiles
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxBytes
	}
	return &FilesystemRunner{cfg: cfg}, nil
}

func (*FilesystemRunner) RequiresWorkspace() bool        { return true }
func (*FilesystemRunner) RequiresNeutralWorkspace() bool { return true }
func (*FilesystemRunner) Close() error                   { return nil }

func (r *FilesystemRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w := input.GetWorkspace()
	if w == nil {
		return errors.New("filesystem publisher requires an attached workspace")
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		return fmt.Errorf("read publication metadata: %w", err)
	}
	releaseName := metadata["git.import.commit"]
	if releaseName == "" {
		releaseName = metadata["git.commit"]
	}
	if releaseName != "" && !commitPattern.MatchString(releaseName) {
		return errors.New("git commit metadata must be a full lowercase Git commit hash")
	}
	if releaseName == "" {
		releaseName = "release-" + time.Now().UTC().Format("20060102T150405.000000000Z")
	}

	root := r.cfg.PublishPath
	lockValue, _ := destinationLocks.LoadOrStore(root, new(sync.Mutex))
	lock, ok := lockValue.(*sync.Mutex)
	if !ok {
		return errors.New("invalid publication lock")
	}
	lock.Lock()
	defer lock.Unlock()

	// #nosec G301 -- Caddy serves these releases from a read-only volume.
	if err := os.MkdirAll(filepath.Join(root, "releases"), 0o755); err != nil {
		return fmt.Errorf("create releases directory: %w", err)
	}
	releasePath := filepath.Join(root, "releases", releaseName)
	if info, err := os.Lstat(releasePath); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("existing release %q is not a regular directory", releaseName)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect existing release: %w", err)
	} else {
		stage, err := os.MkdirTemp(filepath.Join(root, "releases"), ".staging-")
		if err != nil {
			return fmt.Errorf("create staging release: %w", err)
		}
		defer func() {
			if err := os.RemoveAll(stage); err != nil {
				slog.Warn("remove release staging directory", "path", stage, "error", err)
			}
		}()
		// #nosec G302 -- Caddy must traverse the active release as a different user.
		if err := os.Chmod(stage, 0o755); err != nil {
			return fmt.Errorf("set staging release permissions: %w", err)
		}
		if err := copyWorkspaceTree(ctx, filepath.Join(w.Dir(), r.cfg.SourcePath), stage, r.cfg.MaxFiles, r.cfg.MaxBytes); err != nil {
			return err
		}
		if err := os.Rename(stage, releasePath); err != nil {
			return fmt.Errorf("activate immutable release directory: %w", err)
		}
	}
	if err := activateRelease(root, releaseName); err != nil {
		return err
	}
	input.AddMetadata("filesystem.publish.release", releaseName)
	input.AddMetadata("filesystem.publish.path", releasePath)
	return nil
}

func copyWorkspaceTree(ctx context.Context, source, destination string, maxFiles int, maxBytes int64) error {
	info, err := os.Lstat(source)
	if err != nil {
		return fmt.Errorf("inspect workspace source: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("workspace source must be a directory, not a symlink")
	}
	sourceRoot, err := os.OpenRoot(source)
	if err != nil {
		return fmt.Errorf("open workspace source root: %w", err)
	}
	defer func() {
		if err := sourceRoot.Close(); err != nil {
			slog.Warn("close workspace source root", "error", err)
		}
	}()
	destinationRoot, err := os.OpenRoot(destination)
	if err != nil {
		return fmt.Errorf("open staging release root: %w", err)
	}
	defer func() {
		if err := destinationRoot.Close(); err != nil {
			slog.Warn("close staging release root", "error", err)
		}
	}()
	limits := &copyLimits{maxFiles: maxFiles, maxBytes: maxBytes}
	err = filepath.WalkDir(source, func(sourcePath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if sourcePath == source {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("workspace contains symlink %q", sourcePath)
		}
		relative, err := filepath.Rel(source, sourcePath)
		if err != nil || filepath.IsAbs(relative) || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return fmt.Errorf("workspace path escapes its root: %q", sourcePath)
		}
		if entry.IsDir() {
			// #nosec G301 -- public releases require world-readable directory traversal.
			return destinationRoot.MkdirAll(relative, 0o755)
		}
		return copyWorkspaceFile(ctx, sourceRoot, destinationRoot, relative, limits)
	})
	if err != nil {
		return fmt.Errorf("copy workspace into staging release: %w", err)
	}
	return nil
}

type copyLimits struct {
	maxFiles int
	maxBytes int64
	files    int
	bytes    int64
}

func copyWorkspaceFile(ctx context.Context, source, destination *os.Root, relative string, limits *copyLimits) error {
	info, err := source.Lstat(relative)
	if err != nil {
		return fmt.Errorf("inspect workspace file %q: %w", relative, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("workspace contains non-regular file %q", relative)
	}
	limits.files++
	if limits.files > limits.maxFiles {
		return fmt.Errorf("workspace exceeds maxFiles limit of %d", limits.maxFiles)
	}
	remaining := limits.maxBytes - limits.bytes
	if remaining < 0 {
		return fmt.Errorf("workspace exceeds maxBytes limit of %d", limits.maxBytes)
	}
	input, err := source.Open(relative)
	if err != nil {
		return fmt.Errorf("open workspace file %q: %w", relative, err)
	}
	parent := filepath.ToSlash(filepath.Dir(relative))
	if parent != "." {
		// #nosec G301 -- public releases require world-readable directory traversal.
		if err := destination.MkdirAll(parent, 0o755); err != nil {
			return errors.Join(err, input.Close())
		}
	}
	output, err := destination.OpenFile(relative, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return errors.Join(err, input.Close())
	}
	written, copyErr := io.Copy(output, io.LimitReader(input, remaining+1))
	inputCloseErr := input.Close()
	closeErr := output.Close()
	if err := errors.Join(copyErr, inputCloseErr, closeErr); err != nil {
		return err
	}
	limits.bytes += written
	if limits.bytes > limits.maxBytes {
		return fmt.Errorf("workspace exceeds maxBytes limit of %d", limits.maxBytes)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func activateRelease(root, releaseName string) error {
	tmp, err := os.MkdirTemp(root, ".activate-")
	if err != nil {
		return fmt.Errorf("create activation staging directory: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(tmp); err != nil {
			slog.Warn("remove release activation directory", "path", tmp, "error", err)
		}
	}()
	link := filepath.Join(tmp, "current")
	if err := os.Symlink(filepath.Join("releases", releaseName), link); err != nil {
		return fmt.Errorf("create current symlink: %w", err)
	}
	if err := os.Rename(link, filepath.Join(root, "current")); err != nil {
		return fmt.Errorf("atomically activate release: %w", err)
	}
	return nil
}

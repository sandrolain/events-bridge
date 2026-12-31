package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	defaultMaxFiles = 10000
	defaultMaxBytes = int64(256 << 20)
)

var destinationLocks sync.Map

type RunnerConfig struct {
	PublishPath string `mapstructure:"publishPath" validate:"required"`
	SourcePath  string `mapstructure:"sourcePath" default:"." validate:"required"`
	MaxFiles    int    `mapstructure:"maxFiles" default:"10000" validate:"gt=0"`
	MaxBytes    int64  `mapstructure:"maxBytes" default:"268435456" validate:"gt=0"`
	// ReleaseName selects what identifies a release: the Git commit or the published content.
	ReleaseName string `mapstructure:"releaseName" default:"commit" validate:"oneof=commit content"`
	// KeepReleases limits the stored releases, the active one included. Zero keeps all of them.
	KeepReleases int `mapstructure:"keepReleases" default:"0" validate:"gte=0"`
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
	if cfg.ReleaseName == "" {
		cfg.ReleaseName = releaseNameCommit
	}
	if cfg.ReleaseName != releaseNameCommit && cfg.ReleaseName != releaseNameContent {
		return nil, fmt.Errorf("releaseName must be %q or %q", releaseNameCommit, releaseNameContent)
	}
	if cfg.KeepReleases < 0 {
		return nil, errors.New("keepReleases cannot be negative")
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
	source := filepath.Join(w.Dir(), r.cfg.SourcePath)
	root := r.cfg.PublishPath
	lockValue, _ := destinationLocks.LoadOrStore(root, new(sync.Mutex))
	lock, ok := lockValue.(*sync.Mutex)
	if !ok {
		return errors.New("invalid publication lock")
	}
	lock.Lock()
	defer lock.Unlock()

	releaseName, err := r.releaseName(ctx, metadata, source)
	if err != nil {
		return err
	}
	releaseName, err = r.storeRelease(ctx, source, releaseName)
	if err != nil {
		return err
	}
	changed, err := activateRelease(root, releaseName)
	if err != nil {
		return err
	}
	if r.cfg.KeepReleases > 0 {
		// The site is already published, so a retry of the event would not help.
		if err := pruneReleases(ctx, root, releaseName, r.cfg.KeepReleases); err != nil {
			slog.Warn("prune old releases", "path", root, "error", err)
		}
	}
	input.AddMetadata("filesystem.publish.release", releaseName)
	input.AddMetadata("filesystem.publish.path", filepath.Join(root, releasesDir, releaseName))
	input.AddMetadata("filesystem.publish.changed", strconv.FormatBool(changed))
	return nil
}

type treeOptions struct {
	maxFiles int
	maxBytes int64
	// sync flushes each copied file to disk.
	sync bool
}

// treeReader visits a workspace directory. Without a destination it only computes the digest.
type treeReader struct {
	source      *os.Root
	destination *os.Root
	options     treeOptions
	limits      copyLimits
	digest      *treeDigest
}

// readTree walks source and returns the digest of its content. With a destination it also
// copies every entry there, and the digest describes the copied bytes.
func readTree(ctx context.Context, source, destination string, options treeOptions) (string, error) {
	info, err := os.Lstat(source)
	if err != nil {
		return "", fmt.Errorf("inspect workspace source: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("workspace source must be a directory, not a symlink")
	}
	reader := &treeReader{options: options, digest: newTreeDigest()}
	reader.limits = copyLimits{maxFiles: options.maxFiles, maxBytes: options.maxBytes}
	reader.source, err = os.OpenRoot(source)
	if err != nil {
		return "", fmt.Errorf("open workspace source root: %w", err)
	}
	defer closeRoot(reader.source)
	if destination != "" {
		reader.destination, err = os.OpenRoot(destination)
		if err != nil {
			return "", fmt.Errorf("open staging release root: %w", err)
		}
		defer closeRoot(reader.destination)
	}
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
		return reader.visit(ctx, relative, entry.IsDir())
	})
	if err != nil {
		return "", fmt.Errorf("read workspace source: %w", err)
	}
	return reader.digest.String(), nil
}

func closeRoot(root *os.Root) {
	if err := root.Close(); err != nil {
		slog.Warn("close directory root", "path", root.Name(), "error", err)
	}
}

func (r *treeReader) visit(ctx context.Context, relative string, directory bool) error {
	if directory {
		r.digest.addDirectory(relative)
		if r.destination == nil {
			return nil
		}
		// #nosec G301 -- public releases require world-readable directory traversal.
		return r.destination.MkdirAll(relative, 0o755)
	}
	sum, err := readWorkspaceFile(ctx, r.source, r.destination, relative, &r.limits, r.options.sync)
	if err != nil {
		return err
	}
	r.digest.addFile(relative, sum)
	return nil
}

type copyLimits struct {
	maxFiles int
	maxBytes int64
	files    int
	bytes    int64
}

// readWorkspaceFile returns the SHA-256 of one file and, with a destination, copies it there.
func readWorkspaceFile(ctx context.Context, source, destination *os.Root, relative string, limits *copyLimits, sync bool) ([]byte, error) {
	info, err := source.Lstat(relative)
	if err != nil {
		return nil, fmt.Errorf("inspect workspace file %q: %w", relative, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("workspace contains non-regular file %q", relative)
	}
	limits.files++
	if limits.files > limits.maxFiles {
		return nil, fmt.Errorf("workspace exceeds maxFiles limit of %d", limits.maxFiles)
	}
	input, err := source.Open(relative)
	if err != nil {
		return nil, fmt.Errorf("open workspace file %q: %w", relative, err)
	}
	sum := sha256.New()
	reader := io.TeeReader(io.LimitReader(input, limits.maxBytes-limits.bytes+1), sum)
	var written int64
	if destination == nil {
		written, err = io.Copy(io.Discard, reader)
	} else {
		written, err = writeReleaseFile(destination, relative, reader, sync)
	}
	if err := errors.Join(err, input.Close()); err != nil {
		return nil, err
	}
	limits.bytes += written
	if limits.bytes > limits.maxBytes {
		return nil, fmt.Errorf("workspace exceeds maxBytes limit of %d", limits.maxBytes)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return sum.Sum(nil), nil
}

func writeReleaseFile(destination *os.Root, relative string, input io.Reader, sync bool) (int64, error) {
	output, err := destination.OpenFile(relative, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, err
	}
	written, err := io.Copy(output, input)
	if err == nil && sync {
		err = output.Sync()
	}
	return written, errors.Join(err, output.Close())
}

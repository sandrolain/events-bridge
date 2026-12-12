package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/sandrolain/events-bridge/src/buildsource/snapshot"
	"github.com/sandrolain/events-bridge/src/connectors"
)

type FilesystemBuildSourceConfig struct {
	Path     string `mapstructure:"path" validate:"required"`
	MaxFiles int    `mapstructure:"maxFiles" default:"10000" validate:"gt=0"`
	MaxBytes int64  `mapstructure:"maxBytes" default:"268435456" validate:"gt=0"`
}

type FilesystemBuildSource struct {
	cfg *FilesystemBuildSourceConfig
}

func NewBuildSourceConfig() any { return new(FilesystemBuildSourceConfig) }

func NewBuildSource(anyCfg any) (connectors.BuildSource, error) {
	cfg, ok := anyCfg.(*FilesystemBuildSourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if !filepath.IsAbs(cfg.Path) || filepath.Clean(cfg.Path) != cfg.Path {
		return nil, errors.New("path must be an absolute, clean path")
	}
	if cfg.MaxFiles <= 0 {
		cfg.MaxFiles = 10000
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 256 << 20
	}
	info, err := os.Lstat(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("inspect filesystem build source: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("filesystem build source path must be a directory, not a symlink")
	}
	return &FilesystemBuildSource{cfg: cfg}, nil
}

func (*FilesystemBuildSource) Close() error { return nil }

// Snapshot copies the configured directory when called. The Function runner calls
// this at process start/restart and does not watch the source while running.
func (s *FilesystemBuildSource) Snapshot(ctx context.Context, destination string) (connectors.BuildSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return connectors.BuildSnapshot{}, err
	}
	source, err := filepath.Abs(s.cfg.Path)
	if err != nil {
		return connectors.BuildSnapshot{}, fmt.Errorf("resolve filesystem source path: %w", err)
	}
	target, err := filepath.Abs(destination)
	if err != nil {
		return connectors.BuildSnapshot{}, fmt.Errorf("resolve snapshot destination: %w", err)
	}
	if pathsOverlap(source, target) {
		return connectors.BuildSnapshot{}, errors.New("filesystem source and snapshot destination must not overlap")
	}
	revision, err := snapshot.CopyDirectory(ctx, source, target, snapshot.Limits{MaxFiles: s.cfg.MaxFiles, MaxBytes: s.cfg.MaxBytes})
	if err != nil {
		return connectors.BuildSnapshot{}, err
	}
	return connectors.BuildSnapshot{Directory: target, Revision: revision}, nil
}

func pathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	for _, pair := range [][2]string{{a, b}, {b, a}} {
		rel, err := filepath.Rel(pair[0], pair[1])
		if err == nil && rel != "." && filepath.IsLocal(rel) {
			return true
		}
	}
	return false
}

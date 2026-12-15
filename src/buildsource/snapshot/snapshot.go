package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

type Limits struct {
	MaxFiles int
	MaxBytes int64
}

type Writer struct {
	root *os.Root
}

func NewWriter(destination string) (*Writer, error) {
	info, err := os.Lstat(destination)
	if err != nil {
		return nil, fmt.Errorf("inspect snapshot directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("snapshot destination must be a directory, not a symlink")
	}
	entries, err := os.ReadDir(destination)
	if err != nil {
		return nil, fmt.Errorf("read snapshot destination: %w", err)
	}
	if len(entries) != 0 {
		return nil, errors.New("snapshot destination must be empty")
	}
	root, err := os.OpenRoot(destination)
	if err != nil {
		return nil, fmt.Errorf("open snapshot destination: %w", err)
	}
	return &Writer{root: root}, nil
}

func (w *Writer) WriteFile(ctx context.Context, name string, data []byte, mode fs.FileMode) error {
	file, cleanName, err := w.create(ctx, name, mode)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return fmt.Errorf("write snapshot file %q: %w", cleanName, err)
	}
	return nil
}

// WriteStream copies src into a new file without holding it in memory. A positive maxBytes is the
// most bytes the file may receive; a larger source removes the partial file and fails.
func (w *Writer) WriteStream(ctx context.Context, name string, src io.Reader, mode fs.FileMode, maxBytes int64) (int64, error) {
	file, cleanName, err := w.create(ctx, name, mode)
	if err != nil {
		return 0, err
	}
	reader := src
	if maxBytes > 0 {
		reader = io.LimitReader(src, maxBytes+1)
	}
	written, copyErr := io.Copy(file, reader)
	closeErr := file.Close()
	if maxBytes > 0 && written > maxBytes {
		copyErr = errors.Join(copyErr, fmt.Errorf("snapshot file %q exceeds %d bytes", cleanName, maxBytes))
	}
	if err := errors.Join(copyErr, closeErr); err != nil {
		return written, errors.Join(fmt.Errorf("write snapshot file %q: %w", cleanName, err), w.root.Remove(cleanName))
	}
	return written, nil
}

// create validates name, creates its parent directories, and opens the new file exclusively.
func (w *Writer) create(ctx context.Context, name string, mode fs.FileMode) (*os.File, string, error) {
	name = filepath.ToSlash(filepath.Clean(filepath.FromSlash(name)))
	if !fs.ValidPath(name) || name == "." {
		return nil, name, fmt.Errorf("invalid snapshot path %q", name)
	}
	if err := ctx.Err(); err != nil {
		return nil, name, err
	}
	parent := filepath.ToSlash(filepath.Dir(filepath.FromSlash(name)))
	if parent != "." {
		if err := w.root.MkdirAll(parent, 0o700); err != nil {
			return nil, name, fmt.Errorf("create snapshot directory for %q: %w", name, err)
		}
	}
	file, err := w.root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode.Perm())
	if err != nil {
		return nil, name, fmt.Errorf("create snapshot file %q: %w", name, err)
	}
	return file, name, nil
}

func (w *Writer) Close() error { return w.root.Close() }

func CopyDirectory(ctx context.Context, source, destination string, limits Limits) (string, error) {
	sourceInfo, err := os.Lstat(source)
	if err != nil {
		return "", fmt.Errorf("inspect filesystem source: %w", err)
	}
	if !sourceInfo.IsDir() || sourceInfo.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("filesystem source must be a directory, not a symlink")
	}
	writer, err := NewWriter(destination)
	if err != nil {
		return "", err
	}
	sourceRoot, err := os.OpenRoot(source)
	if err != nil {
		return "", errors.Join(fmt.Errorf("open filesystem source: %w", err), writer.Close())
	}
	digest := sha256.New()
	state := copyState{ctx: ctx, limits: limits, writer: writer, source: sourceRoot, digest: digest}
	err = filepath.WalkDir(source, func(fullPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if fullPath == source {
			return nil
		}
		return state.copyEntry(source, fullPath, entry)
	})
	closeErr := errors.Join(writer.Close(), sourceRoot.Close())
	if err := errors.Join(err, closeErr); err != nil {
		return "", errors.Join(err, Discard(destination))
	}
	return "sha256:" + hex.EncodeToString(digest.Sum(nil)), nil
}

type copyState struct {
	ctx    context.Context
	limits Limits
	writer *Writer
	source *os.Root
	digest hash.Hash
	files  int
	bytes  int64
}

func (s *copyState) copyEntry(sourceRoot, fullPath string, entry fs.DirEntry) error {
	if entry.Type()&os.ModeSymlink != 0 {
		return fmt.Errorf("filesystem source contains symlink %q", fullPath)
	}
	info, err := entry.Info()
	if err != nil {
		return fmt.Errorf("inspect filesystem entry %q: %w", fullPath, err)
	}
	if info.IsDir() {
		return nil
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("filesystem source contains unsupported file %q", fullPath)
	}
	if s.limits.MaxFiles > 0 && s.files >= s.limits.MaxFiles {
		return fmt.Errorf("filesystem snapshot exceeds %d files at %q", s.limits.MaxFiles, fullPath)
	}
	relative, err := filepath.Rel(sourceRoot, fullPath)
	if err != nil || !fs.ValidPath(filepath.ToSlash(relative)) {
		return fmt.Errorf("invalid filesystem snapshot path %q", fullPath)
	}
	file, err := s.source.Open(filepath.ToSlash(relative))
	if err != nil {
		return fmt.Errorf("open filesystem source file %q: %w", relative, err)
	}
	remaining := s.limits.MaxBytes - s.bytes
	var data []byte
	if s.limits.MaxBytes > 0 {
		data, err = io.ReadAll(io.LimitReader(file, remaining+1))
	} else {
		data, err = io.ReadAll(file)
	}
	closeErr := file.Close()
	if err := errors.Join(err, closeErr); err != nil {
		return fmt.Errorf("read filesystem source file %q: %w", relative, err)
	}
	if s.limits.MaxBytes > 0 && int64(len(data)) > remaining {
		return fmt.Errorf("filesystem snapshot exceeds %d bytes at %q", s.limits.MaxBytes, relative)
	}
	name := filepath.ToSlash(relative)
	mode := os.FileMode(0o600)
	if info.Mode()&0o111 != 0 {
		mode = 0o700
	}
	if err := s.writer.WriteFile(s.ctx, name, data, mode); err != nil {
		return err
	}
	if _, err := io.WriteString(s.digest, name+"\x00"+mode.String()+"\x00"); err != nil {
		return fmt.Errorf("hash filesystem snapshot path %q: %w", name, err)
	}
	if _, err := s.digest.Write(data); err != nil {
		return fmt.Errorf("hash filesystem snapshot file %q: %w", name, err)
	}
	s.files++
	s.bytes += int64(len(data))
	return nil
}

func Discard(destination string) error {
	if err := os.RemoveAll(destination); err != nil {
		return fmt.Errorf("discard partial snapshot: %w", err)
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		return fmt.Errorf("restore empty snapshot directory: %w", err)
	}
	return nil
}

func IsEmptyDirectory(path string) (bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return false, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return false, errors.New("snapshot destination must be a directory, not a symlink")
	}
	entries, err := os.ReadDir(path)
	return len(entries) == 0, err
}

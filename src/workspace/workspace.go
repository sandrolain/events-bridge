// Package workspace provides attempt-scoped, policy-checked filesystem access.
package workspace

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
)

var (
	ErrDenied = errors.New("workspace operation denied")
	ErrClosed = errors.New("workspace closed")
)

type Operation string

const (
	Read        Operation = "read"
	Write       Operation = "write"
	Materialize Operation = "materialize"
	List        Operation = "list"
)

type SnapshotRef struct {
	RepositoryID string `json:"repositoryId"`
	Commit       string `json:"commit"`
}

type Policy struct {
	ReadPaths  []string
	WritePaths []string
	MaxRead    int64
	MaxWrite   int64
	MaxPatch   int64
}

type AuditEvent struct {
	Operation Operation
	Path      string
	Bytes     int64
	Err       error
}

type Auditor func(AuditEvent)

type Workspace struct {
	root             *os.Root
	dir              string
	policy           Policy
	audit            Auditor
	ref              SnapshotRef
	virtualID        string
	patchDir         string
	patchRepo        *git.Repository
	baseTree         *object.Tree
	baseFiles        map[string]struct{}
	maxSnapshotBytes int64
	patchMu          sync.Mutex
	patchReady       bool
	patchData        []byte
	patchHash        string
	patchErr         error
	mu               sync.Mutex
	closed           bool
}

// NewTemp creates a private directory for one processing attempt.
func NewTemp(parent string, policy Policy, audit Auditor) (*Workspace, error) {
	return newTemp(parent, policy, audit, SnapshotRef{})
}

func newTemp(parent string, policy Policy, audit Auditor, ref SnapshotRef) (*Workspace, error) {
	dir, err := os.MkdirTemp(parent, "events-bridge-workspace-")
	if err != nil {
		return nil, fmt.Errorf("create workspace: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open workspace root: %w", err), os.RemoveAll(dir))
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, errors.Join(fmt.Errorf("create workspace identifier: %w", err), root.Close(), os.RemoveAll(dir))
	}
	return &Workspace{root: root, dir: dir, policy: policy, audit: audit, ref: ref, virtualID: hex.EncodeToString(id[:])}, nil
}

// Dir returns the host path for trusted runtime components only.
func (w *Workspace) Dir() string { return w.dir }

func (w *Workspace) Ref() SnapshotRef { return w.ref }

// VirtualRoot returns the logical URI root for agent-facing artifact paths.
func (w *Workspace) VirtualRoot() string { return "event://" + w.virtualID }

// VirtualPath turns a workspace-relative path into an event-scoped URI.
func (w *Workspace) VirtualPath(name string) (string, error) {
	clean, err := cleanPath(name)
	if err != nil {
		return "", err
	}
	return w.VirtualRoot() + "/" + clean, nil
}

// ResolveVirtualPath accepts only URIs minted for this workspace.
func (w *Workspace) ResolveVirtualPath(uri string) (string, error) {
	prefix := w.VirtualRoot() + "/"
	if !strings.HasPrefix(uri, prefix) {
		return "", fmt.Errorf("%w: artifact URI is outside this event context", ErrDenied)
	}
	return cleanPath(strings.TrimPrefix(uri, prefix))
}

// ListFiles recursively lists policy-visible files as event-scoped URIs.
func (w *Workspace) ListFiles(directoryURI string) ([]string, error) {
	directory := ""
	if directoryURI != w.VirtualRoot() {
		var err error
		directory, err = w.ResolveVirtualPath(directoryURI)
		if err != nil {
			w.record(List, directoryURI, 0, err)
			return nil, err
		}
	}
	if !w.canList(directory) {
		err := fmt.Errorf("%w: list %s", ErrDenied, directory)
		w.record(List, directory, 0, err)
		return nil, err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		err := ErrClosed
		w.record(List, directory, 0, err)
		return nil, err
	}
	w.mu.Unlock()
	paths, err := w.listFilesRecursive(directory, 1000)
	if err != nil {
		w.record(List, directory, 0, err)
		return nil, err
	}
	sort.Strings(paths)
	w.record(List, directory, int64(len(paths)), nil)
	return paths, nil
}

func (w *Workspace) listFilesRecursive(directory string, remaining int) ([]string, error) {
	if remaining <= 0 {
		return nil, fmt.Errorf("workspace listing exceeds 1000 artifacts")
	}
	openName := directory
	if openName == "" {
		openName = "."
	}
	f, err := w.root.Open(openName)
	if err != nil {
		return nil, err
	}
	entries, readErr := f.ReadDir(-1)
	err = errors.Join(readErr, f.Close())
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if directory != "" {
			name = directory + "/" + name
		}
		if entry.IsDir() {
			children, childErr := w.listFilesRecursive(name, remaining-len(paths))
			if childErr != nil {
				return nil, childErr
			}
			paths = append(paths, children...)
		} else if entry.Type().IsRegular() && (w.authorize(Read, name) == nil || w.authorize(Write, name) == nil) {
			uri, pathErr := w.VirtualPath(name)
			if pathErr == nil {
				paths = append(paths, uri)
			}
		}
		if len(paths) > 1000 {
			return nil, fmt.Errorf("workspace listing exceeds 1000 artifacts")
		}
	}
	return paths, nil
}

func (w *Workspace) canList(directory string) bool {
	for _, allowed := range append(append([]string(nil), w.policy.ReadPaths...), w.policy.WritePaths...) {
		if allowed == "." {
			return true
		}
		clean, err := cleanPath(allowed)
		if err != nil {
			continue
		}
		if directory == "" || directory == clean || strings.HasPrefix(clean, directory+"/") || strings.HasPrefix(directory, clean+"/") {
			return true
		}
	}
	return false
}

func (w *Workspace) ReadFile(name string) ([]byte, error) {
	if err := w.authorize(Read, name); err != nil {
		w.record(Read, name, 0, err)
		return nil, err
	}
	f, err := w.open(name)
	if err != nil {
		w.record(Read, name, 0, err)
		return nil, err
	}
	limit := w.policy.MaxRead
	if limit <= 0 {
		limit = 1 << 20
	}
	data, readErr := io.ReadAll(io.LimitReader(f, limit+1))
	closeErr := f.Close()
	err = errors.Join(readErr, closeErr)
	if err == nil && int64(len(data)) > limit {
		err = fmt.Errorf("workspace read exceeds %d bytes", limit)
		data = nil
	}
	w.record(Read, name, int64(len(data)), err)
	return data, err
}

func (w *Workspace) WriteFile(name string, data []byte) error {
	if err := w.authorize(Write, name); err != nil {
		w.record(Write, name, int64(len(data)), err)
		return err
	}
	limit := w.policy.MaxWrite
	if limit <= 0 {
		limit = 1 << 20
	}
	if int64(len(data)) > limit {
		err := fmt.Errorf("workspace write exceeds %d bytes", limit)
		w.record(Write, name, int64(len(data)), err)
		return err
	}
	clean, err := cleanPath(name)
	if err == nil {
		dir := filepath.ToSlash(filepath.Dir(clean))
		if dir != "." {
			err = w.root.MkdirAll(dir, 0o750)
		}
	}
	if err == nil {
		err = w.root.WriteFile(clean, data, 0o600)
	}
	w.record(Write, name, int64(len(data)), err)
	return err
}

func (w *Workspace) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()
	rootErr := w.root.Close()
	removeErr := os.RemoveAll(w.dir)
	var patchErr error
	if w.patchDir != "" {
		patchErr = os.RemoveAll(w.patchDir)
	}
	return errors.Join(rootErr, removeErr, patchErr)
}

func (w *Workspace) authorize(op Operation, name string) error {
	clean, err := cleanPath(name)
	if err != nil {
		return err
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if closed {
		return ErrClosed
	}
	paths := w.policy.ReadPaths
	if op == Write {
		paths = w.policy.WritePaths
	}
	for _, allowed := range paths {
		if allowed == "." {
			return nil
		}
		allowed, err := cleanPath(allowed)
		if err != nil {
			continue
		}
		if clean == allowed || strings.HasPrefix(clean, allowed+"/") {
			return nil
		}
	}
	return fmt.Errorf("%w: %s %s", ErrDenied, op, clean)
}

func (w *Workspace) materializeFile(name string, data []byte) error {
	clean, err := cleanPath(name)
	if err == nil {
		dir := filepath.ToSlash(filepath.Dir(clean))
		if dir != "." {
			err = w.root.MkdirAll(dir, 0o750)
		}
	}
	if err == nil {
		err = w.root.WriteFile(clean, data, 0o600)
	}
	w.record(Materialize, name, int64(len(data)), err)
	return err
}

func (w *Workspace) open(name string) (*os.File, error) {
	clean, err := cleanPath(name)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	return w.root.Open(clean)
}

func (w *Workspace) record(op Operation, name string, size int64, err error) {
	if w.audit != nil {
		clean, cleanErr := cleanPath(name)
		if cleanErr != nil {
			clean = name
		}
		w.audit(AuditEvent{Operation: op, Path: clean, Bytes: size, Err: err})
	}
}

func cleanPath(name string) (string, error) {
	name = filepath.ToSlash(name)
	if !fs.ValidPath(name) || name == "." {
		return "", fmt.Errorf("%w: invalid path %q", ErrDenied, name)
	}
	return name, nil
}

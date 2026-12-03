// Package workspace provides attempt-scoped, policy-checked filesystem access.
package workspace

import (
	"crypto/rand"
	"encoding/base64"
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
	ErrDenied               = errors.New("workspace operation denied")
	ErrClosed               = errors.New("workspace closed")
	ErrEventDataUnavailable = errors.New("event data unavailable")
)

type Operation string

const (
	Read          Operation = "read"
	Write         Operation = "write"
	Materialize   Operation = "materialize"
	List          Operation = "list"
	ReadEventData Operation = "read-event-data"
	ReadPayload   Operation = "read-payload"
	WritePayload  Operation = "write-payload"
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
	eventData        []byte
	hasEventData     bool
	payload          []byte
	hasPayload       bool
	payloadModified  bool
	patchDir         string
	patchRepo        *git.Repository
	patchBaseCommit  string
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

// HasSnapshot reports whether this workspace has a Git baseline for patch output.
func (w *Workspace) HasSnapshot() bool { return w.patchRepo != nil && w.baseTree != nil }

// InvalidatePatch forces the next patch request to inspect the current tree again.
func (w *Workspace) InvalidatePatch() {
	w.patchMu.Lock()
	w.patchReady = false
	w.patchData = nil
	w.patchHash = ""
	w.patchErr = nil
	w.patchMu.Unlock()
}

// VirtualRoot returns the logical URI root for agent-facing artifact paths.
func (w *Workspace) VirtualRoot() string { return "event://" + w.virtualID }

// EventDataURI returns the distinct logical URI for the original event payload.
func (w *Workspace) EventDataURI() string { return "event-data://" + w.virtualID + "/data" }

// EventPayloadURI returns the distinct logical URI for the mutable pipeline payload.
func (w *Workspace) EventPayloadURI() string { return "event-payload://" + w.virtualID + "/data" }

// SetEventData stores the original source payload separately from snapshot files.
func (w *Workspace) SetEventData(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.hasEventData {
		return errors.New("event data is already set")
	}
	w.eventData = make([]byte, len(data))
	copy(w.eventData, data)
	w.hasEventData = true
	return nil
}

func (w *Workspace) HasEventData() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.hasEventData
}

// SetPayload stores the current pipeline payload separately from snapshot files.
func (w *Workspace) SetPayload(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.hasPayload {
		return errors.New("event payload is already set")
	}
	w.payload = make([]byte, len(data))
	copy(w.payload, data)
	w.hasPayload = true
	return nil
}

// RefreshPayload replaces the payload view for the current runner pass.
func (w *Workspace) RefreshPayload(data []byte, present bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	w.payload = nil
	w.hasPayload = present
	w.payloadModified = false
	if present {
		w.payload = append([]byte(nil), data...)
	}
	return nil
}

func (w *Workspace) HasPayload() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.hasPayload
}

func (w *Workspace) PayloadModified() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.payloadModified
}

// ReadWrittenPayload returns the current pass write without applying MaxRead.
func (w *Workspace) ReadWrittenPayload() ([]byte, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, false, ErrClosed
	}
	if !w.payloadModified {
		return nil, false, nil
	}
	if !w.hasPayload {
		return nil, false, ErrEventDataUnavailable
	}
	data := make([]byte, len(w.payload))
	copy(data, w.payload)
	return data, true, nil
}

// ReadPayload returns an exact copy of the current pipeline payload.
func (w *Workspace) ReadPayload(uri string) ([]byte, error) {
	if uri != w.EventPayloadURI() {
		err := fmt.Errorf("%w: event payload URI is outside this event context", ErrDenied)
		w.record(ReadPayload, uri, 0, err)
		return nil, err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.record(ReadPayload, uri, 0, ErrClosed)
		return nil, ErrClosed
	}
	if !w.hasPayload {
		w.mu.Unlock()
		w.record(ReadPayload, uri, 0, ErrEventDataUnavailable)
		return nil, ErrEventDataUnavailable
	}
	limit := w.readLimit()
	if int64(len(w.payload)) > limit {
		w.mu.Unlock()
		err := fmt.Errorf("event payload read exceeds %d bytes", limit)
		w.record(ReadPayload, uri, 0, err)
		return nil, err
	}
	data := make([]byte, len(w.payload))
	copy(data, w.payload)
	w.mu.Unlock()
	w.record(ReadPayload, uri, int64(len(data)), nil)
	return data, nil
}

// WritePayload replaces the current pipeline payload for this event.
func (w *Workspace) WritePayload(uri string, data []byte) error {
	if uri != w.EventPayloadURI() {
		err := fmt.Errorf("%w: event payload URI is outside this event context", ErrDenied)
		w.record(WritePayload, uri, int64(len(data)), err)
		return err
	}
	limit := w.policy.MaxWrite
	if limit <= 0 {
		limit = 1 << 20
	}
	if int64(len(data)) > limit {
		err := fmt.Errorf("event payload write exceeds %d bytes", limit)
		w.record(WritePayload, uri, int64(len(data)), err)
		return err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.record(WritePayload, uri, int64(len(data)), ErrClosed)
		return ErrClosed
	}
	w.payload = make([]byte, len(data))
	copy(w.payload, data)
	w.hasPayload = true
	w.payloadModified = true
	w.mu.Unlock()
	w.record(WritePayload, uri, int64(len(data)), nil)
	return nil
}

// WritePayloadBase64 decodes a bounded base64 payload before replacing the current value.
func (w *Workspace) WritePayloadBase64(uri, encoded string) error {
	if uri != w.EventPayloadURI() {
		err := fmt.Errorf("%w: event payload URI is outside this event context", ErrDenied)
		w.record(WritePayload, uri, int64(len(encoded)), err)
		return err
	}
	limit := w.writeLimit()
	maxInt64 := int64(^uint64(0) >> 1)
	groups := limit / 3
	maxEncoded := maxInt64
	if groups <= (maxInt64-4)/4 {
		maxEncoded = groups * 4
		if limit%3 != 0 {
			maxEncoded += 4
		}
	}
	if int64(len(encoded)) > maxEncoded {
		err := fmt.Errorf("event payload write exceeds %d bytes", limit)
		w.record(WritePayload, uri, int64(len(encoded)), err)
		return err
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		wrapped := fmt.Errorf("decode event payload base64: %w", err)
		w.record(WritePayload, uri, int64(len(encoded)), wrapped)
		return wrapped
	}
	return w.WritePayload(uri, data)
}

func (w *Workspace) writeLimit() int64 {
	if w.policy.MaxWrite > 0 {
		return w.policy.MaxWrite
	}
	return 1 << 20
}

// ReadEventData returns an exact copy of the original payload for its event URI.
func (w *Workspace) ReadEventData(uri string) ([]byte, error) {
	if uri != w.EventDataURI() {
		err := fmt.Errorf("%w: event data URI is outside this event context", ErrDenied)
		w.record(ReadEventData, uri, 0, err)
		return nil, err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.record(ReadEventData, uri, 0, ErrClosed)
		return nil, ErrClosed
	}
	if !w.hasEventData {
		w.mu.Unlock()
		w.record(ReadEventData, uri, 0, ErrEventDataUnavailable)
		return nil, ErrEventDataUnavailable
	}
	limit := w.readLimit()
	if int64(len(w.eventData)) > limit {
		w.mu.Unlock()
		err := fmt.Errorf("event data read exceeds %d bytes", limit)
		w.record(ReadEventData, uri, 0, err)
		return nil, err
	}
	data := make([]byte, len(w.eventData))
	copy(data, w.eventData)
	w.mu.Unlock()
	w.record(ReadEventData, uri, int64(len(data)), nil)
	return data, nil
}

func (w *Workspace) readLimit() int64 {
	if w.policy.MaxRead > 0 {
		return w.policy.MaxRead
	}
	return 1 << 20
}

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
	if directory == "" && (w.HasEventData() || w.HasPayload()) {
		if len(paths)+boolInt(w.HasEventData())+boolInt(w.HasPayload()) > 1000 {
			err := fmt.Errorf("workspace listing exceeds 1000 artifacts")
			w.record(List, directory, 0, err)
			return nil, err
		}
		if w.HasEventData() {
			paths = append(paths, w.EventDataURI())
		}
		if w.HasPayload() {
			paths = append(paths, w.EventPayloadURI())
		}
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
	if err == nil {
		w.InvalidatePatch()
	}
	return err
}

// ImportFile materializes a trusted source file while preserving its executable bit.
func (w *Workspace) ImportFile(name string, data []byte, mode fs.FileMode, overwrite bool) error {
	if err := w.authorize(Write, name); err != nil {
		return err
	}
	limit := w.policy.MaxWrite
	if limit <= 0 {
		limit = 1 << 20
	}
	if int64(len(data)) > limit {
		return fmt.Errorf("workspace write exceeds %d bytes", limit)
	}
	clean, err := cleanPath(name)
	if err != nil {
		return err
	}
	if info, statErr := w.root.Stat(clean); statErr == nil {
		if info.IsDir() {
			return fmt.Errorf("file-directory collision at %q", clean)
		}
		if !overwrite {
			return fmt.Errorf("workspace path %q already exists", clean)
		}
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return fmt.Errorf("inspect workspace path %q: %w", clean, statErr)
	}
	dir := filepath.ToSlash(filepath.Dir(clean))
	if dir != "." {
		if err := w.root.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create workspace directory for %q: %w", clean, err)
		}
	}
	if mode.Perm()&0o111 != 0 {
		mode = 0o700
	} else {
		mode = 0o600
	}
	f, err := w.root.OpenFile(clean, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return fmt.Errorf("create workspace file %q: %w", clean, err)
	}
	n, writeErr := f.Write(data)
	if writeErr == nil && n != len(data) {
		writeErr = io.ErrShortWrite
	}
	modeErr := f.Chmod(mode)
	closeErr := f.Close()
	if err := errors.Join(writeErr, modeErr, closeErr); err != nil {
		return fmt.Errorf("write workspace file %q: %w", clean, err)
	}
	w.InvalidatePatch()
	return nil
}

func (w *Workspace) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.eventData = nil
	w.hasEventData = false
	w.payload = nil
	w.hasPayload = false
	w.payloadModified = false
	w.mu.Unlock()
	rootErr := w.root.Close()
	removeErr := os.RemoveAll(w.dir)
	var patchErr error
	if w.patchDir != "" {
		patchErr = os.RemoveAll(w.patchDir)
	}
	return errors.Join(rootErr, removeErr, patchErr)
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/google/uuid"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	defaultAggregateWindow = 100 * time.Millisecond
	defaultEmitInterval    = time.Second
	defaultMaxPaths        = 1000
	backendQueueSize       = 256
)

type SourceConfig struct {
	Path            string        `mapstructure:"path" validate:"required"`
	Include         []string      `mapstructure:"include"`
	Exclude         []string      `mapstructure:"exclude"`
	AggregateWindow time.Duration `mapstructure:"aggregateWindow" default:"100ms" validate:"gt=0"`
	EmitInterval    time.Duration `mapstructure:"emitInterval" default:"1s" validate:"gt=0"`
	MaxPaths        int           `mapstructure:"maxPaths" default:"1000" validate:"gt=0"`
}

func (*SourceConfig) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{}
}

type watchEvent struct {
	event fsnotify.Event
	err   error
}

type filesystemWatcher interface {
	Add(string) error
	Close() error
	Events() <-chan fsnotify.Event
	Errors() <-chan error
}

type fsnotifyWatcher struct{ watcher *fsnotify.Watcher }

func (w *fsnotifyWatcher) Add(path string) error         { return w.watcher.Add(path) }
func (w *fsnotifyWatcher) Close() error                  { return w.watcher.Close() }
func (w *fsnotifyWatcher) Events() <-chan fsnotify.Event { return w.watcher.Events }
func (w *fsnotifyWatcher) Errors() <-chan error          { return w.watcher.Errors }
func newFSNotifyWatcher() (filesystemWatcher, error) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	return &fsnotifyWatcher{watcher: watcher}, nil
}

type sourceTimer interface {
	C() <-chan time.Time
	Stop() bool
	Reset(time.Duration) bool
}

type sourceClock interface {
	Now() time.Time
	NewTimer(time.Duration) sourceTimer
}

type realSourceClock struct{}
type realSourceTimer struct{ timer *time.Timer }

func (realSourceClock) Now() time.Time { return time.Now() }
func (realSourceClock) NewTimer(d time.Duration) sourceTimer {
	return &realSourceTimer{timer: time.NewTimer(d)}
}
func (t *realSourceTimer) C() <-chan time.Time        { return t.timer.C }
func (t *realSourceTimer) Stop() bool                 { return t.timer.Stop() }
func (t *realSourceTimer) Reset(d time.Duration) bool { return t.timer.Reset(d) }

type FilesystemSource struct {
	connectors.FaultGuard
	cfg SourceConfig
	log *slog.Logger

	watcherFactory func() (filesystemWatcher, error)
	clock          sourceClock

	mu       sync.Mutex
	started  bool
	close    sync.Once
	closeErr error
	cancel   context.CancelFunc
	done     chan struct{}
	c        chan *message.RunnerMessage
	watcher  filesystemWatcher
	lost     atomic.Bool
}

func NewSourceConfig() any { return new(SourceConfig) }

func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if !filepath.IsAbs(cfg.Path) || filepath.Clean(cfg.Path) != cfg.Path {
		return nil, errors.New("path must be an absolute, clean directory path")
	}
	if cfg.AggregateWindow <= 0 {
		cfg.AggregateWindow = defaultAggregateWindow
	}
	if cfg.EmitInterval <= 0 {
		cfg.EmitInterval = defaultEmitInterval
	}
	if cfg.MaxPaths <= 0 {
		cfg.MaxPaths = defaultMaxPaths
	}
	for _, pattern := range append(append([]string{}, cfg.Include...), cfg.Exclude...) {
		if _, err := path.Match(pattern, "example"); err != nil {
			return nil, fmt.Errorf("invalid filesystem filter %q: %w", pattern, err)
		}
	}
	return &FilesystemSource{
		cfg:            *cfg,
		log:            slog.Default().With("context", "Filesystem Source"),
		watcherFactory: newFSNotifyWatcher,
		clock:          realSourceClock{},
	}, nil
}

func (s *FilesystemSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return s.cfg.SettlementCapabilities()
}

func (s *FilesystemSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.log = connectors.LoggerFromContext(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil, errors.New("filesystem source produce already called")
	}
	if buffer < 0 {
		return nil, errors.New("filesystem source buffer cannot be negative")
	}
	info, err := os.Lstat(s.cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("inspect watched directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("filesystem source path must be a directory, not a symlink")
	}
	watcher, err := s.watcherFactory()
	if err != nil {
		return nil, fmt.Errorf("create filesystem watcher: %w", err)
	}
	if err := watcher.Add(s.cfg.Path); err != nil {
		return nil, errors.Join(fmt.Errorf("watch filesystem directory: %w", err), watcher.Close())
	}
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- Close invokes the retained cancel function.
	s.started = true
	s.cancel = cancel
	s.done = make(chan struct{})
	s.c = make(chan *message.RunnerMessage, buffer)
	s.watcher = watcher
	incoming := make(chan watchEvent, backendQueueSize)
	lossWake := make(chan struct{}, 1)
	go func() { defer s.Recover("filesystem backend watcher"); s.readBackend(ctx, watcher, incoming, lossWake) }()
	go func() { defer s.Recover("filesystem event loop"); s.run(ctx, incoming, lossWake) }()
	return s.c, nil
}

func (s *FilesystemSource) Close() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	cancel, watcher, done := s.cancel, s.watcher, s.done
	s.mu.Unlock()
	s.close.Do(func() {
		cancel()
		s.closeErr = watcher.Close()
		<-done
	})
	return s.closeErr
}

func (s *FilesystemSource) readBackend(ctx context.Context, watcher filesystemWatcher, incoming chan<- watchEvent, lossWake chan<- struct{}) {
	markLost := func() {
		s.lost.Store(true)
		select {
		case lossWake <- struct{}{}:
		default:
		}
	}
	queue := func(item watchEvent) {
		select {
		case incoming <- item:
		default:
			markLost()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-watcher.Events():
			if !ok {
				s.failClosedBackendStream(ctx, "filesystem event stream closed")
				return
			}
			queue(watchEvent{event: event})
		case err, ok := <-watcher.Errors():
			if !ok {
				s.failClosedBackendStream(ctx, "filesystem error stream closed")
				return
			}
			queue(watchEvent{err: err})
		}
	}
}

func (s *FilesystemSource) failClosedBackendStream(ctx context.Context, reason string) {
	if ctx.Err() != nil {
		return
	}
	s.Fail("filesystem backend watcher", errors.New(reason))
	if s.cancel != nil {
		s.cancel()
	}
}

type pendingChange struct {
	operations map[string]struct{}
	count      int
}

type filesystemChange struct {
	Path       string   `json:"path"`
	Operations []string `json:"operations"`
	Aggregated bool     `json:"aggregated"`
}

type filesystemBatch struct {
	Changes           []filesystemChange `json:"changes"`
	Incomplete        bool               `json:"incomplete"`
	LostEvents        bool               `json:"lostEvents"`
	IncompleteReasons []string           `json:"incompleteReasons,omitempty"`
}

func (s *FilesystemSource) run(ctx context.Context, incoming <-chan watchEvent, lossWake <-chan struct{}) {
	defer s.Recover("filesystem event loop")
	defer close(s.done)
	defer close(s.c)
	timer := s.clock.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var timerC <-chan time.Time
	pending := make(map[string]*pendingChange)
	reasons := make(map[string]struct{})
	var batchStarted time.Time
	var lastEmit time.Time
	for {
		batchStarted = s.captureBackendLoss(pending, reasons, batchStarted)
		if len(pending) > 0 || len(reasons) > 0 {
			due := s.batchDue(batchStarted, lastEmit)
			now := s.clock.Now()
			if !now.Before(due) {
				if !s.emitBatch(ctx, pending, reasons) {
					return
				}
				lastEmit = now
				pending = make(map[string]*pendingChange)
				reasons = make(map[string]struct{})
				batchStarted = time.Time{}
				timerC = nil
				continue
			}
			if timerC == nil {
				timer.Reset(due.Sub(now))
				timerC = timer.C()
			}
		} else {
			timerC = nil
		}
		select {
		case <-ctx.Done():
			return
		case <-lossWake:
		case item, ok := <-incoming:
			if !ok {
				return
			}
			batchStarted = s.recordEvent(item, pending, reasons, batchStarted)
		case <-timerC:
			timerC = nil
		}
	}
}

func (s *FilesystemSource) captureBackendLoss(pending map[string]*pendingChange, reasons map[string]struct{}, started time.Time) time.Time {
	if s.lost.Swap(false) {
		reasons["backend-buffer-overflow"] = struct{}{}
		if len(pending) == 0 && started.IsZero() {
			return s.clock.Now()
		}
	}
	return started
}

func (s *FilesystemSource) batchDue(started, lastEmit time.Time) time.Time {
	due := started.Add(s.cfg.AggregateWindow)
	if !lastEmit.IsZero() && lastEmit.Add(s.cfg.EmitInterval).After(due) {
		return lastEmit.Add(s.cfg.EmitInterval)
	}
	return due
}

func (s *FilesystemSource) emitBatch(ctx context.Context, pending map[string]*pendingChange, reasons map[string]struct{}) bool {
	msg, err := newFilesystemMessage(buildFilesystemBatch(pending, reasons))
	if err != nil {
		s.log.Error("encode filesystem event batch", "error", err)
		return true
	}
	select {
	case s.c <- msg:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *FilesystemSource) recordEvent(item watchEvent, pending map[string]*pendingChange, reasons map[string]struct{}, started time.Time) time.Time {
	if item.err != nil {
		reason := "backend-error"
		if errors.Is(item.err, fsnotify.ErrEventOverflow) {
			reason = "backend-overflow"
		}
		reasons[reason] = struct{}{}
		if len(pending) == 0 && started.IsZero() {
			return s.clock.Now()
		}
		return started
	}
	relative, ops, ok := s.normalizeEvent(item.event)
	if !ok {
		return started
	}
	if len(pending) == 0 && len(reasons) == 0 && started.IsZero() {
		started = s.clock.Now()
	}
	change, exists := pending[relative]
	if !exists {
		if len(pending) >= s.cfg.MaxPaths {
			reasons["path-limit"] = struct{}{}
			if started.IsZero() {
				started = s.clock.Now()
			}
			return started
		}
		change = &pendingChange{operations: make(map[string]struct{})}
		pending[relative] = change
	}
	change.count++
	for _, operation := range ops {
		change.operations[operation] = struct{}{}
	}
	return started
}

func (s *FilesystemSource) normalizeEvent(event fsnotify.Event) (string, []string, bool) {
	relative, err := filepath.Rel(s.cfg.Path, event.Name)
	if err != nil || relative == "." || filepath.IsAbs(relative) || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", nil, false
	}
	relative = filepath.ToSlash(relative)
	if !fs.ValidPath(relative) || !s.matches(relative) {
		return "", nil, false
	}
	ops := make([]string, 0, 4)
	if event.Has(fsnotify.Create) {
		ops = append(ops, "create")
	}
	if event.Has(fsnotify.Write) {
		ops = append(ops, "write")
	}
	if event.Has(fsnotify.Remove) {
		ops = append(ops, "remove")
	}
	if event.Has(fsnotify.Rename) {
		ops = append(ops, "rename")
	}
	return relative, ops, len(ops) > 0
}

func (s *FilesystemSource) matches(relative string) bool {
	if len(s.cfg.Include) > 0 {
		matched := false
		for _, pattern := range s.cfg.Include {
			ok, err := path.Match(pattern, relative)
			if err == nil && ok {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, pattern := range s.cfg.Exclude {
		ok, err := path.Match(pattern, relative)
		if err == nil && ok {
			return false
		}
	}
	return true
}

func buildFilesystemBatch(pending map[string]*pendingChange, reasons map[string]struct{}) filesystemBatch {
	paths := make([]string, 0, len(pending))
	for name := range pending {
		paths = append(paths, name)
	}
	sort.Strings(paths)
	batch := filesystemBatch{Changes: make([]filesystemChange, 0, len(paths))}
	for _, name := range paths {
		change := pending[name]
		operations := make([]string, 0, len(change.operations))
		for operation := range change.operations {
			operations = append(operations, operation)
		}
		sort.Strings(operations)
		batch.Changes = append(batch.Changes, filesystemChange{Path: name, Operations: operations, Aggregated: change.count > 1})
	}
	if len(reasons) > 0 {
		batch.Incomplete = true
		batch.LostEvents = true
		batch.IncompleteReasons = make([]string, 0, len(reasons))
		for reason := range reasons {
			batch.IncompleteReasons = append(batch.IncompleteReasons, reason)
		}
		sort.Strings(batch.IncompleteReasons)
	}
	return batch
}

func newFilesystemMessage(batch filesystemBatch) (*message.RunnerMessage, error) {
	encoded, err := json.Marshal(batch)
	if err != nil {
		return nil, err
	}
	original := &filesystemSourceMessage{
		id: uuid.NewString(),
		metadata: map[string]string{
			"filesystem.event.batch":      string(encoded),
			"filesystem.event.incomplete": fmt.Sprint(batch.Incomplete),
			"filesystem.event.lostEvents": fmt.Sprint(batch.LostEvents),
		},
	}
	return message.NewRunnerMessage(original), nil
}

type filesystemSourceMessage struct {
	id       string
	metadata map[string]string
}

func (m *filesystemSourceMessage) GetID() []byte { return []byte(m.id) }
func (m *filesystemSourceMessage) GetMetadata() (map[string]string, error) {
	metadata := make(map[string]string, len(m.metadata))
	for key, value := range m.metadata {
		metadata[key] = value
	}
	return metadata, nil
}
func (*filesystemSourceMessage) GetData() ([]byte, error) { return nil, nil }
func (*filesystemSourceMessage) Ack(*message.Reply) error { return nil }
func (*filesystemSourceMessage) Nak() error               { return nil }

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestFilesystemSourceCanRestartAfterClose(t *testing.T) {
	root := t.TempDir()
	baseline := runtime.NumGoroutine()
	cfg := &SourceConfig{Path: root, AggregateWindow: time.Millisecond, EmitInterval: time.Hour, MaxPaths: 8}
	for i := 0; i < 3; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		stream, err := source.Produce(context.Background(), 0)
		require.NoError(t, err)
		require.NotNil(t, stream)
		require.NoError(t, source.Close())
		require.NoError(t, source.Close())
	}
	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 10*time.Millisecond)
}

func TestFilesystemSourceNormalizesAndFiltersEvents(t *testing.T) {
	root := t.TempDir()
	source := &FilesystemSource{cfg: SourceConfig{Path: root, Include: []string{"public/**"}, Exclude: []string{"public/private/**"}}}
	for _, test := range []struct {
		name string
		path string
		ops  fsnotify.Op
		want string
		ok   bool
	}{
		{name: "included operation set", path: filepath.Join(root, "public", "index.html"), ops: fsnotify.Create | fsnotify.Write | fsnotify.Remove, want: "public/index.html", ok: true},
		{name: "excluded path", path: filepath.Join(root, "public", "private", "key"), ops: fsnotify.Write},
		{name: "outside root", path: filepath.Join(root, "..", "outside"), ops: fsnotify.Write},
		{name: "no supported operation", path: filepath.Join(root, "public", "index.html"), ops: fsnotify.Chmod, want: "public/index.html"},
	} {
		t.Run(test.name, func(t *testing.T) {
			path, operations, ok := source.normalizeEvent(fsnotify.Event{Name: test.path, Op: test.ops})
			if ok != test.ok || path != test.want {
				t.Fatalf("normalizeEvent() = %q, %v, %v; want %q, %v", path, operations, ok, test.want, test.ok)
			}
			if test.ok && (len(operations) != 3 || operations[0] != "create" || operations[1] != "write" || operations[2] != "remove") {
				t.Fatalf("operations = %v; want sorted create/write/remove", operations)
			}
		})
	}
}

func TestFilesystemSourceMessageExposesBatchAndNoSettlement(t *testing.T) {
	msg := &filesystemSourceMessage{id: "event-id", metadata: map[string]string{"filesystem.event.incomplete": "false"}}
	if got := string(msg.GetID()); got != "event-id" {
		t.Fatalf("GetID() = %q; want event-id", got)
	}
	if got, err := msg.GetData(); err != nil || got != nil {
		t.Fatalf("GetData() = %q, %v; want nil data", got, err)
	}
	if got, err := msg.GetMetadata(); err != nil || got["filesystem.event.incomplete"] != "false" {
		t.Fatalf("GetMetadata() = %#v, %v; want source metadata", got, err)
	}
	if err := msg.Ack(nil); err != nil {
		t.Fatalf("Ack() = %v; want no-op", err)
	}
	if err := msg.Nak(); err != nil {
		t.Fatalf("Nak() = %v; want no-op", err)
	}
}

func TestFilesystemEventLoopReportsPanicAndClosesChannels(t *testing.T) {
	source := &FilesystemSource{done: make(chan struct{}), c: make(chan *message.RunnerMessage)}
	faults := make(chan error, 1)
	source.SetFaultHandler(func(err error) { faults <- err })

	source.run(context.Background(), make(chan watchEvent), make(chan struct{}))

	select {
	case <-faults:
	case <-time.After(time.Second):
		t.Fatal("loop panic was not reported")
	}
	select {
	case <-source.done:
	default:
		t.Fatal("loop completion channel was not closed")
	}
	select {
	case _, ok := <-source.c:
		if ok {
			t.Fatal("event channel remains open")
		}
	default:
		t.Fatal("event channel remains open")
	}
}

type testFilesystemWatcher struct {
	events chan fsnotify.Event
	errors chan error
	added  string
}

type testSourceClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*testSourceTimer
	resets chan time.Time
}

type testSourceTimer struct {
	clock   *testSourceClock
	channel chan time.Time
	due     time.Time
	active  bool
}

func newTestSourceClock() *testSourceClock {
	return &testSourceClock{now: time.Unix(1, 0), resets: make(chan time.Time, 16)}
}

func (c *testSourceClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testSourceClock) NewTimer(time.Duration) sourceTimer {
	timer := &testSourceTimer{clock: c, channel: make(chan time.Time, 1)}
	c.mu.Lock()
	c.timers = append(c.timers, timer)
	c.mu.Unlock()
	return timer
}

func (t *testSourceTimer) C() <-chan time.Time { return t.channel }
func (t *testSourceTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	wasActive := t.active
	t.active = false
	return wasActive
}
func (t *testSourceTimer) Reset(delay time.Duration) bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	wasActive := t.active
	t.due = t.clock.now.Add(delay)
	t.active = true
	select {
	case <-t.channel:
	default:
	}
	t.clock.resets <- t.due
	return wasActive
}
func (c *testSourceClock) Advance(delay time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(delay)
	for _, timer := range c.timers {
		if timer.active && !timer.due.After(c.now) {
			timer.active = false
			select {
			case timer.channel <- c.now:
			default:
			}
		}
	}
	c.mu.Unlock()
}

func (w *testFilesystemWatcher) Add(path string) error         { w.added = path; return nil }
func (*testFilesystemWatcher) Close() error                    { return nil }
func (w *testFilesystemWatcher) Events() <-chan fsnotify.Event { return w.events }
func (w *testFilesystemWatcher) Errors() <-chan error          { return w.errors }

func TestFilesystemSourceAggregatesAndSignalsPathLimit(t *testing.T) {
	root := t.TempDir()
	backend := &testFilesystemWatcher{events: make(chan fsnotify.Event, 8), errors: make(chan error, 8)}
	source, err := NewSource(&SourceConfig{Path: root, AggregateWindow: 20 * time.Millisecond, EmitInterval: 100 * time.Millisecond, MaxPaths: 1})
	if err != nil {
		t.Fatal(err)
	}
	fsSource := source.(*FilesystemSource)
	fsSource.watcherFactory = func() (filesystemWatcher, error) { return backend, nil }
	output, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	if backend.added != root {
		t.Fatalf("watched path = %q, want %q", backend.added, root)
	}
	backend.events <- fsnotify.Event{Name: filepath.Join(root, "a.txt"), Op: fsnotify.Write}
	backend.events <- fsnotify.Event{Name: filepath.Join(root, "a.txt"), Op: fsnotify.Write}
	backend.events <- fsnotify.Event{Name: filepath.Join(root, "b.txt"), Op: fsnotify.Create}
	batch := receiveFilesystemBatch(t, output)
	if !batch.Incomplete || !batch.LostEvents || len(batch.Changes) != 1 || batch.Changes[0].Path != "a.txt" || !batch.Changes[0].Aggregated {
		t.Fatalf("batch = %+v; want one aggregated path and an incomplete loss signal", batch)
	}
	if len(batch.IncompleteReasons) != 1 || batch.IncompleteReasons[0] != "path-limit" {
		t.Fatalf("incomplete reasons = %v; want path-limit", batch.IncompleteReasons)
	}
}

func TestFilesystemSourceReportsBackendOverflowAndRateLimitsBatches(t *testing.T) {
	root := t.TempDir()
	backend := &testFilesystemWatcher{events: make(chan fsnotify.Event, 8), errors: make(chan error, 8)}
	source, err := NewSource(&SourceConfig{Path: root, AggregateWindow: 10 * time.Millisecond, EmitInterval: 150 * time.Millisecond, MaxPaths: 4})
	if err != nil {
		t.Fatal(err)
	}
	fsSource := source.(*FilesystemSource)
	fsSource.watcherFactory = func() (filesystemWatcher, error) { return backend, nil }
	output, err := source.Produce(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	backend.errors <- fsnotify.ErrEventOverflow
	first := receiveFilesystemBatch(t, output)
	if !first.Incomplete || !first.LostEvents || len(first.IncompleteReasons) != 1 || first.IncompleteReasons[0] != "backend-overflow" {
		t.Fatalf("overflow batch = %+v", first)
	}
	backend.events <- fsnotify.Event{Name: filepath.Join(root, "later.txt"), Op: fsnotify.Create}
	select {
	case batch := <-output:
		t.Fatalf("rate-limited batch emitted too early: %+v", batch)
	case <-time.After(35 * time.Millisecond):
	}
	second := receiveFilesystemBatch(t, output)
	if len(second.Changes) != 1 || second.Changes[0].Path != "later.txt" {
		t.Fatalf("second batch = %+v", second)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, ok := <-output; ok {
		t.Fatal("output channel remained open after Close")
	}
}

func TestFilesystemSourceUsesMaximumAggregationWindowAndControlledRateLimit(t *testing.T) {
	clock := newTestSourceClock()
	root := t.TempDir()
	source := &FilesystemSource{
		cfg:   SourceConfig{Path: root, AggregateWindow: time.Second, EmitInterval: 3 * time.Second, MaxPaths: 8},
		log:   slog.Default(),
		clock: clock,
		c:     make(chan *message.RunnerMessage, 4),
		done:  make(chan struct{}),
	}
	incoming := make(chan watchEvent, 8)
	ctx, cancel := context.WithCancel(context.Background())
	go source.run(ctx, incoming, make(chan struct{}, 1))
	defer func() {
		cancel()
		<-source.done
	}()
	incoming <- watchEvent{event: fsnotify.Event{Name: filepath.Join(root, "a.txt"), Op: fsnotify.Create}}
	<-clock.resets
	clock.Advance(500 * time.Millisecond)
	incoming <- watchEvent{event: fsnotify.Event{Name: filepath.Join(root, "a.txt"), Op: fsnotify.Write}}
	waitForQueueDrain(t, incoming)
	clock.Advance(500 * time.Millisecond)
	first := receiveFilesystemBatch(t, source.c)
	if len(first.Changes) != 1 || first.Changes[0].Path != "a.txt" || !first.Changes[0].Aggregated {
		t.Fatalf("first controlled batch = %+v", first)
	}

	incoming <- watchEvent{event: fsnotify.Event{Name: filepath.Join(root, "b.txt"), Op: fsnotify.Write}}
	<-clock.resets
	clock.Advance(time.Second)
	select {
	case batch := <-source.c:
		t.Fatalf("second batch ignored the emission interval: %+v", batch)
	default:
	}
	clock.Advance(2 * time.Second)
	second := receiveFilesystemBatch(t, source.c)
	if len(second.Changes) != 1 || second.Changes[0].Path != "b.txt" {
		t.Fatalf("second controlled batch = %+v", second)
	}
}

func waitForQueueDrain(t *testing.T, queue <-chan watchEvent) {
	t.Helper()
	deadline := time.After(time.Second)
	for len(queue) > 0 {
		select {
		case <-deadline:
			t.Fatal("event loop did not drain its test queue")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	time.Sleep(time.Millisecond)
}

func TestFilesystemSourceBoundsQueueWhenConsumerIsSlow(t *testing.T) {
	backend := &testFilesystemWatcher{events: make(chan fsnotify.Event, backendQueueSize+1), errors: make(chan error, 1)}
	source := &FilesystemSource{log: slog.Default()}
	incoming := make(chan watchEvent, backendQueueSize)
	lossWake := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		source.readBackend(ctx, backend, incoming, lossWake)
	}()
	for i := 0; i < backendQueueSize+1; i++ {
		backend.events <- fsnotify.Event{Name: fmt.Sprintf("/watch/file-%03d", i), Op: fsnotify.Create}
	}
	deadline := time.After(time.Second)
	for !source.lost.Load() {
		select {
		case <-deadline:
			t.Fatal("slow-consumer overflow was not recorded")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if got := len(incoming); got != backendQueueSize {
		t.Fatalf("bounded queue length = %d, want %d", got, backendQueueSize)
	}
	cancel()
	<-done
}

func TestFilesystemSourceFiltersPaths(t *testing.T) {
	source, err := NewSource(&SourceConfig{Path: t.TempDir(), Include: []string{"*.json"}, Exclude: []string{"*.tmp"}})
	if err != nil {
		t.Fatal(err)
	}
	watcher := source.(*FilesystemSource)
	for _, test := range []struct {
		path string
		want bool
	}{{"event.json", true}, {"event.tmp", false}, {"event.txt", false}} {
		if got := watcher.matches(test.path); got != test.want {
			t.Errorf("matches(%q) = %v, want %v", test.path, got, test.want)
		}
	}
}

func TestFilesystemSourceWatchesLocalCreateWriteAndRename(t *testing.T) {
	root := t.TempDir()
	sourceValue, err := NewSource(&SourceConfig{Path: root, AggregateWindow: 5 * time.Millisecond, EmitInterval: 5 * time.Millisecond, MaxPaths: 16})
	if err != nil {
		t.Fatal(err)
	}
	output, err := sourceValue.Produce(context.Background(), 16)
	if err != nil {
		t.Fatal(err)
	}
	defer sourceValue.Close()
	oldPath := filepath.Join(root, "before.txt")
	newPath := filepath.Join(root, "after.txt")
	if err := os.WriteFile(oldPath, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]map[string]bool)
	waitForFilesystemOperations(t, output, seen, time.Second, func() bool { return seen["before.txt"]["create"] })
	if err := os.WriteFile(oldPath, []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitForFilesystemOperations(t, output, seen, time.Second, func() bool { return seen["before.txt"]["write"] })
	if err := os.Rename(oldPath, newPath); err != nil {
		t.Fatal(err)
	}
	waitForFilesystemOperations(t, output, seen, time.Second, func() bool {
		return (seen["before.txt"]["rename"] || seen["before.txt"]["remove"]) && seen["after.txt"]["create"]
	})
}

func waitForFilesystemOperations(t *testing.T, output <-chan *message.RunnerMessage, seen map[string]map[string]bool, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.After(timeout)
	for !condition() {
		select {
		case msg, ok := <-output:
			if !ok {
				t.Fatal("source stopped before all local filesystem events arrived")
			}
			batch := decodeFilesystemBatch(t, msg)
			for _, change := range batch.Changes {
				if seen[change.Path] == nil {
					seen[change.Path] = make(map[string]bool)
				}
				for _, operation := range change.Operations {
					seen[change.Path][operation] = true
				}
			}
		case <-deadline:
			t.Fatalf("local create/write/rename events not observed: %v", seen)
		}
	}
}

func TestFilesystemSourceRejectsInvalidPathAndFilter(t *testing.T) {
	if _, err := NewSource(&SourceConfig{Path: filepath.Join(t.TempDir(), "missing")}); err != nil {
		t.Fatalf("construction should defer filesystem access until Produce: %v", err)
	}
	if _, err := NewSource(&SourceConfig{Path: t.TempDir(), Include: []string{"["}}); err == nil {
		t.Fatal("invalid glob filter was accepted")
	}
	link := filepath.Join(t.TempDir(), "watch-link")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	source, err := NewSource(&SourceConfig{Path: link})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Produce(context.Background(), 0); err == nil {
		t.Fatal("symlink watch root was accepted")
	}
}

func receiveFilesystemBatch(t *testing.T, output <-chan *message.RunnerMessage) filesystemBatch {
	t.Helper()
	select {
	case msg, ok := <-output:
		if !ok {
			t.Fatal("filesystem source closed before emitting a batch")
		}
		return decodeFilesystemBatch(t, msg)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for filesystem batch")
		return filesystemBatch{}
	}
}

func decodeFilesystemBatch(t *testing.T, msg *message.RunnerMessage) filesystemBatch {
	t.Helper()
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	var batch filesystemBatch
	if err := json.Unmarshal([]byte(metadata["filesystem.event.batch"]), &batch); err != nil {
		t.Fatal(err)
	}
	if metadata["filesystem.event.incomplete"] != fmt.Sprint(batch.Incomplete) || metadata["filesystem.event.lostEvents"] != fmt.Sprint(batch.LostEvents) {
		t.Fatalf("summary metadata disagrees with batch: %+v %v", batch, metadata)
	}
	if len(batch.Changes) == 0 && !batch.Incomplete {
		t.Fatal("empty complete batches must not be emitted")
	}
	return batch
}

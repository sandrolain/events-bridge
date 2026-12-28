package functionmanager

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
)

// The revision of the fake source is also the Dockerfile of its snapshot, and its prefix selects the
// behaviour of the fake engine: fail, slow (until released), never (ready) or anything else.
type fakeSource struct {
	mu        sync.Mutex
	revision  string
	err       error
	panics    bool
	revisions int
	snapshots int
	closed    int
}

func (s *fakeSource) Revision(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.panics {
		panic("source panic")
	}
	s.revisions++
	return s.revision, s.err
}

func (s *fakeSource) Snapshot(_ context.Context, directory string) (connectors.BuildSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshots++
	if s.err != nil {
		return connectors.BuildSnapshot{}, s.err
	}
	err := os.WriteFile(filepath.Join(directory, "Dockerfile"), []byte(s.revision+"\n"), 0o600)
	return connectors.BuildSnapshot{Directory: directory, Revision: s.revision}, err
}

func (s *fakeSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed++
	return nil
}

func (s *fakeSource) set(revision string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision, s.err = revision, err
}

func (s *fakeSource) count(counter *int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return *counter
}

// onceSource hides the revisions of fakeSource.
type onceSource struct{ source *fakeSource }

func (s onceSource) Snapshot(ctx context.Context, directory string) (connectors.BuildSnapshot, error) {
	return s.source.Snapshot(ctx, directory)
}
func (s onceSource) Close() error { return s.source.Close() }

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

type managerFixture struct {
	t       *testing.T
	root    string
	control string
	source  *fakeSource
	logs    *syncBuffer
	config  ManagerConfig
}

func newManagerFixture(t *testing.T) *managerFixture {
	t.Helper()
	f := &managerFixture{t: t, root: shortSocketDir(t), control: t.TempDir(), source: &fakeSource{revision: "ok-1"}, logs: &syncBuffer{}}
	cli := filepath.Join(t.TempDir(), "docker")
	script := `#!/bin/sh
ctl="` + f.control + `"
printf '%s\n' "$*" >> "$ctl/calls"
for last; do :; done
case "$1" in
version)
	# A down engine answers again after its third failed check.
	if [ -e "$ctl/down" ]; then
		echo >> "$ctl/failed-checks"
		[ "$(wc -l < "$ctl/failed-checks")" -lt 3 ] || rm "$ctl/down"
		echo "cannot connect" >&2; exit 1
	fi
	echo 29 ;;
build)
	[ ! -e "$ctl/down" ] || { echo "cannot connect" >&2; exit 1; }
	content=$(cat "$last/Dockerfile")
	case "$content" in
	fail*) echo "build output line" >&2; exit 1 ;;
	slow*) while [ ! -e "$ctl/release" ]; do sleep 0.01; done ;;
	esac
	while [ "$1" != "--tag" ]; do shift; done
	mkdir -p "$ctl/images/$(dirname "$2")"
	echo "$content" > "$ctl/images/$2" ;;
run)
	subpath=$(printf '%s\n' "$*" | sed 's/.*volume-subpath=\([^,]*\),.*/\1/')
	case "$(cat "$ctl/images/$last")" in never*) ;; *) echo "$subpath" > "$ctl/ready/$(basename "$subpath")" ;; esac ;;
container) printf '{"State":{"Running":true,"ExitCode":0},"Config":{"Labels":{}}}' ;;
logs) echo "container output line" ;;
esac
`
	if err := os.WriteFile(cli, []byte(script), 0o755); err != nil { //nolint:gosec // the test CLI must be executable
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(f.control, "ready"), 0o700); err != nil {
		t.Fatal(err)
	}
	f.serve()
	fn := validFunction(f.root)
	fn.BuildTimeout, fn.ReadyTimeout = 5*time.Second, 5*time.Second
	f.config = ManagerConfig{
		Function: fn, Source: f.source, PollInterval: 5 * time.Millisecond, CallTimeout: 50 * time.Millisecond,
		Engine: Engine{Binary: cli}, Logger: slog.New(slog.NewTextHandler(f.logs, nil)),
		removalMargin: 10 * time.Millisecond,
	}
	return f
}

// serve listens on the socket of every version that the fake engine reports as ready.
func (f *managerFixture) serve() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		listeners := map[string]net.Listener{}
		defer func() {
			for _, listener := range listeners {
				_ = listener.Close()
			}
		}()
		for {
			entries, _ := os.ReadDir(filepath.Join(f.control, "ready"))
			for _, entry := range entries {
				if _, ok := listeners[entry.Name()]; ok {
					continue
				}
				subpath, err := os.ReadFile(filepath.Join(f.control, "ready", entry.Name())) //nolint:gosec // test directory
				if err != nil || !strings.HasSuffix(string(subpath), "\n") {
					continue
				}
				listener, err := net.Listen("unix", filepath.Join(f.root, strings.TrimSpace(string(subpath)), "f.sock"))
				if err == nil {
					listeners[entry.Name()] = listener
				}
			}
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	f.t.Cleanup(func() { close(stop); <-done })
}

func (f *managerFixture) start() *Manager {
	f.t.Helper()
	lock, err := AcquireLock(f.root, f.config.Function.Name)
	if err != nil {
		f.t.Fatal(err)
	}
	f.config.Lock = lock
	manager := StartManager(f.config)
	f.t.Cleanup(func() { _ = manager.Close() })
	return manager
}

func (f *managerFixture) calls(command string) []string {
	data, _ := os.ReadFile(filepath.Join(f.control, "calls")) //nolint:gosec // test directory
	var found []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, command+" ") {
			found = append(found, line)
		}
	}
	return found
}

func (f *managerFixture) touch(name string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.control, name), nil, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *managerFixture) link() string {
	target, _ := os.Readlink(filepath.Join(f.root, "alpha", "active"))
	return target
}

func (f *managerFixture) await(what string, condition func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			f.t.Fatalf("timeout waiting for %s\ncalls: %q\nlogs: %s", what, f.calls("run"), f.logs.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// awaitLink waits for the link to change and returns the new target.
func (f *managerFixture) awaitLink(previous string) string {
	f.t.Helper()
	f.await("a new active version", func() bool { return f.link() != "" && f.link() != previous })
	return f.link()
}

func (f *managerFixture) awaitPolls(n int) {
	f.t.Helper()
	start := f.source.count(&f.source.revisions)
	f.await("further polls", func() bool { return f.source.count(&f.source.revisions) >= start+n })
}

// removed reports whether the container and the directory of the version that target names are gone.
func (f *managerFixture) removed(target string) bool {
	id := strings.TrimSuffix(target, "/f.sock")
	if _, err := os.Stat(filepath.Join(f.root, "alpha", id)); !errors.Is(err, os.ErrNotExist) {
		return false
	}
	for _, call := range f.calls("rm") {
		if strings.HasSuffix(call, "-"+id) {
			return true
		}
	}
	return false
}

func (f *managerFixture) assertReleased() {
	f.t.Helper()
	lock, err := AcquireLock(f.root, "alpha")
	if err != nil {
		f.t.Fatalf("lock not released: %v", err)
	}
	if err := lock.Release(); err != nil {
		f.t.Fatal(err)
	}
	if closed := f.source.count(&f.source.closed); closed != 1 {
		f.t.Fatalf("source closed %d times", closed)
	}
}

func TestAcquireLock(t *testing.T) {
	root := shortSocketDir(t)
	first, err := AcquireLock(root, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AcquireLock(root, "alpha"); err == nil || !strings.Contains(err.Error(), `"alpha" is already managed`) {
		t.Fatalf("second lock error = %v", err)
	}
	other, err := AcquireLock(root, "beta")
	if err != nil {
		t.Fatal(err)
	}
	for _, lock := range []*Lock{first, first, other} {
		if err := lock.Release(); err != nil {
			t.Fatal(err)
		}
	}
	again, err := AcquireLock(root, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Release(); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][2]string{{"relative", "alpha"}, {root, ".manager"}} {
		if _, err := AcquireLock(invalid[0], invalid[1]); err == nil {
			t.Errorf("AcquireLock(%q, %q) succeeded", invalid[0], invalid[1])
		}
	}
}

func TestManagerDeploysAndReplaces(t *testing.T) {
	f := newManagerFixture(t)
	f.config.CallTimeout = 300 * time.Millisecond
	manager := f.start()
	first := f.awaitLink("")
	f.awaitPolls(2)
	if len(f.calls("run")) != 1 || f.removed(first) {
		t.Fatalf("unchanged revision was deployed again: %q", f.calls("run"))
	}

	changed := time.Now()
	f.source.set("ok-2", nil)
	second := f.awaitLink(first)
	if f.removed(first) {
		t.Fatal("old version removed before the call timeout")
	}
	f.await("removal of the old version", func() bool { return f.removed(first) })
	if elapsed := time.Since(changed); elapsed < 300*time.Millisecond {
		t.Fatalf("old version removed after %s", elapsed)
	}
	if f.removed(second) || f.link() != second {
		t.Fatal("active version removed")
	}
	entries, err := filepath.Glob(filepath.Join(f.root, ".manager", "alpha", "snapshot-*"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("snapshots left: %v, %v", entries, err)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	if !f.removed(second) || f.link() != "" {
		t.Fatal("Close left the active version or its link")
	}
	f.assertReleased()
}

func TestManagerRejectsRevision(t *testing.T) {
	for _, test := range []struct {
		revision, output string
		edit             func(*Function)
	}{
		{"fail-2", "build output line", func(*Function) {}},
		{"slow-2", "deadline exceeded", func(fn *Function) { fn.BuildTimeout = 300 * time.Millisecond }},
		{"never-2", "container output line", func(fn *Function) { fn.ReadyTimeout = 1500 * time.Millisecond }},
	} {
		t.Run(test.revision, func(t *testing.T) {
			f := newManagerFixture(t)
			test.edit(&f.config.Function)
			f.start()
			first := f.awaitLink("")
			f.source.set(test.revision, nil)
			f.await("rejection", func() bool { return strings.Contains(f.logs.String(), "revision rejected") })
			builds := len(f.calls("build"))
			f.awaitPolls(3)
			if len(f.calls("build")) != builds || f.link() != first || f.removed(first) {
				t.Fatalf("builds = %q, link = %q", f.calls("build"), f.link())
			}
			logs := f.logs.String()
			if strings.Count(logs, "revision rejected") != 1 || !strings.Contains(logs, test.output) || strings.Contains(logs, "secret-value") {
				t.Fatalf("logs: %s", logs)
			}
			f.source.set("ok-3", nil)
			f.awaitLink(first)
		})
	}
}

func TestManagerChecksAgainAfterDeployment(t *testing.T) {
	f := newManagerFixture(t)
	f.config.PollInterval = time.Hour
	f.source.set("slow-1", nil)
	f.start()
	f.await("the build", func() bool { return len(f.calls("build")) == 1 })
	f.source.set("ok-2", nil)
	f.touch("release")
	f.await("the newer revision", func() bool { return len(f.calls("run")) == 2 })
	f.await("its activation", func() bool { return strings.Contains(f.logs.String(), "revision=ok-2") })
}

func TestManagerRetriesUnreachableEngine(t *testing.T) {
	f := newManagerFixture(t)
	f.start()
	first := f.awaitLink("")
	f.touch("down")
	f.source.set("ok-2", nil)
	f.awaitLink(first)
	if len(f.calls("version")) != 3 || len(f.calls("build")) != 5 || strings.Contains(f.logs.String(), "rejected") {
		t.Fatalf("checks = %q, builds = %q, logs: %s", f.calls("version"), f.calls("build"), f.logs.String())
	}
}

func TestManagerRetriesSourceError(t *testing.T) {
	f := newManagerFixture(t)
	f.source.set("", errors.New("source offline"))
	f.start()
	f.awaitPolls(2)
	if len(f.calls("build")) != 0 || f.link() != "" {
		t.Fatal("deployed without a source")
	}
	f.source.set("ok-1", nil)
	f.awaitLink("")
	if strings.Contains(f.logs.String(), "rejected") {
		t.Fatal("source error rejected a revision")
	}
}

func TestManagerDeploysSourceWithoutRevisionOnce(t *testing.T) {
	for _, revision := range []string{"ok-1", "fail-1"} {
		t.Run(revision, func(t *testing.T) {
			f := newManagerFixture(t)
			f.source.set(revision, nil)
			f.config.Source = onceSource{f.source}
			f.start()
			f.await("the deployment", func() bool {
				return strings.Contains(f.logs.String(), "version active") || strings.Contains(f.logs.String(), "rejected")
			})
			time.Sleep(10 * f.config.PollInterval) // there is nothing to await: no further poll may happen
			if got := f.source.count(&f.source.snapshots); got != 1 {
				t.Fatalf("snapshots = %d", got)
			}
		})
	}
}

func TestManagerClose(t *testing.T) {
	t.Run("during a build", func(t *testing.T) {
		f := newManagerFixture(t)
		f.source.set("slow-1", nil)
		manager := f.start()
		f.await("the build", func() bool { return len(f.calls("build")) == 1 })
		started := time.Now()
		if err := manager.Close(); err != nil {
			t.Fatal(err)
		}
		if time.Since(started) > 3*time.Second || len(f.calls("run")) != 0 || strings.Contains(f.logs.String(), "rejected") {
			t.Fatalf("elapsed = %s, logs: %s", time.Since(started), f.logs.String())
		}
		f.assertReleased()
	})
	t.Run("before a version is ready", func(t *testing.T) {
		f := newManagerFixture(t)
		f.source.set("never-1", nil)
		manager := f.start()
		f.await("the start", func() bool { return len(f.calls("run")) == 1 })
		if err := manager.Close(); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(filepath.Join(f.root, "alpha"))
		if err != nil || len(entries) != 0 || len(f.calls("rm")) != 1 {
			t.Fatalf("left %v, %v, removals %q", entries, err, f.calls("rm"))
		}
		f.assertReleased()
	})
	t.Run("while an old version waits", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.CallTimeout = time.Hour
		manager := f.start()
		first := f.awaitLink("")
		f.source.set("ok-2", nil)
		second := f.awaitLink(first)
		for range 2 {
			if err := manager.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if !f.removed(first) || !f.removed(second) || f.link() != "" {
			t.Fatalf("versions left: %q", f.calls("rm"))
		}
		f.assertReleased()
	})
}

func TestManagerPanicIsReported(t *testing.T) {
	f := newManagerFixture(t)
	f.source.panics = true
	reported := make(chan error, 1)
	faults := new(connectors.FaultGuard)
	faults.SetFaultHandler(func(err error) { reported <- err })
	f.config.Faults = faults
	manager := f.start()
	select {
	case <-reported:
	case <-time.After(5 * time.Second):
		t.Fatal("panic not reported")
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	f.assertReleased()
}

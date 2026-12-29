package functionmanager

import (
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
)

// kept reports whether the version that target names still has its container, running, and its socket.
func (f *managerFixture) kept(target string) bool {
	container, ok := f.containers()[versionID(target)]
	return ok && container.Running && socketAlive(filepath.Join(f.root, "alpha", target))
}

func TestManagerKeepRunningIsAdoptedByTheNextManager(t *testing.T) {
	f := newManagerFixture(t)
	f.config.KeepRunning = true
	first := f.start()
	target := f.awaitLink("")
	f.savedState("ok-1")
	before := f.containers()[versionID(target)]
	f.close(first)
	if !f.kept(target) || f.link() != target || len(f.calls("stop")) != 0 || len(f.calls("rm")) != 0 {
		t.Fatalf("Close did not leave the function running: link %q, rm %q", f.link(), f.calls("rm"))
	}
	f.assertReleased()

	f.start()
	f.awaitLog("function version adopted")
	f.awaitPolls(3)
	after := f.containers()[versionID(target)]
	if f.link() != target || after.Name != before.Name || !after.Running || len(f.calls("run")) != 1 || len(f.calls("stop")) != 0 {
		t.Fatalf("function not adopted: link %q, runs %q, stops %q", f.link(), f.calls("run"), f.calls("stop"))
	}
}

func TestManagerKeepRunningLeavesWaitingVersion(t *testing.T) {
	f := newManagerFixture(t)
	f.config.KeepRunning, f.config.CallTimeout = true, time.Hour
	manager := f.start()
	first := f.awaitLink("")
	f.source.set("ok-2", nil)
	second := f.awaitLink(first)
	f.savedState("ok-2")
	f.close(manager)
	if !f.kept(first) || !f.kept(second) || f.link() != second || len(f.calls("rm")) != 0 {
		t.Fatalf("versions not left: link %q, rm %q", f.link(), f.calls("rm"))
	}

	f.config.CallTimeout = 20 * time.Millisecond
	f.start()
	f.await("the removal of the old version", func() bool { return f.removed(first) })
	if !f.kept(second) || f.link() != second || len(f.calls("run")) != 2 {
		t.Fatalf("active version changed: link %q, runs %q", f.link(), f.calls("run"))
	}
}

func TestManagerKeepRunningRemovesUnactivatedVersion(t *testing.T) {
	f := newManagerFixture(t)
	f.config.KeepRunning = true
	manager := f.start()
	first := f.awaitLink("")
	f.source.set("never-2", nil)
	f.await("the start of the second version", func() bool { return len(f.calls("run")) == 2 })
	f.close(manager)
	if !f.kept(first) || f.link() != first || len(f.containers()) != 1 || len(f.calls("rm")) != 1 {
		t.Fatalf("containers %v, link %q, rm %q", f.containers(), f.link(), f.calls("rm"))
	}
	f.assertReleased()
}

func TestManagerKeepRunningLeavesFunctionAfterFault(t *testing.T) {
	f := newManagerFixture(t)
	f.config.KeepRunning = true
	faults := new(connectors.FaultGuard)
	reported := make(chan error, 1)
	faults.SetFaultHandler(func(err error) { reported <- err })
	f.config.Faults = faults
	manager := f.start()
	target := f.awaitLink("")
	f.source.mu.Lock()
	f.source.panics = true
	f.source.mu.Unlock()
	<-reported
	f.close(manager)
	if !f.kept(target) || f.link() != target {
		t.Fatalf("function removed after a fault: rm %q", f.calls("rm"))
	}
}

func TestSecondManagerErrorNamesTheCauses(t *testing.T) {
	root := shortSocketDir(t)
	lock, err := AcquireLock(root, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Release() }()
	_, err = AcquireLock(root, "alpha")
	for _, want := range []string{`"alpha" is already managed`, "unique", "function-manager", "EB_FUNCTION_MANAGER=external"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not contain %q", err, want)
		}
	}
}

func TestManagerKeepRunningRemovesVersionReturnedDuringClose(t *testing.T) {
	f := newManagerFixture(t)
	f.config.KeepRunning = true
	manager := f.start()
	first := f.awaitLink("")
	f.engine().write(f.engine().path("hold"), []byte("ok-2"))
	f.source.set("ok-2", nil)
	f.await("the start of the second version", func() bool { return len(f.calls("run")) == 2 })
	closed := make(chan error, 1)
	go func() { closed <- manager.Close() }()
	<-manager.ctx.Done()
	// The new version answers as soon as its start ends, so the worker returns it to the shutdown.
	_, subpath, _ := strings.Cut(f.calls("run")[1], "volume-subpath=")
	subpath, _, _ = strings.Cut(subpath, ",")
	listener, err := net.Listen("unix", filepath.Join(f.root, subpath, "f.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	f.touch("release")
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if !f.kept(first) || f.link() != first || len(f.containers()) != 1 {
		t.Fatalf("containers %v, link %q", f.containers(), f.link())
	}
}

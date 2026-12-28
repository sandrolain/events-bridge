package functionmanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func (f *managerFixture) engine() fakeEngine { return fakeEngine{f.control} }

func (f *managerFixture) unmark(name string) {
	f.t.Helper()
	if err := os.Remove(filepath.Join(f.control, name)); err != nil {
		f.t.Fatal(err)
	}
}

// containers returns the containers of the fake engine by version identifier.
func (f *managerFixture) containers() map[string]fakeContainer {
	found := map[string]fakeContainer{}
	for _, container := range f.engine().containers() {
		found[container.Labels[versionLabel]] = container
	}
	return found
}

func versionID(target string) string { return strings.TrimSuffix(target, "/f.sock") }

// kill stops the container of the version that target names, as a crash does.
func (f *managerFixture) kill(target string) {
	f.t.Helper()
	container, ok := f.containers()[versionID(target)]
	if !ok {
		f.t.Fatalf("no container for %q", target)
	}
	f.engine().stop(container.Name, 137)
}

func (f *managerFixture) logged(text string) bool { return strings.Contains(f.logs.String(), text) }

func (f *managerFixture) awaitLog(text string) {
	f.t.Helper()
	f.await("the log "+text, func() bool { return f.logged(text) })
}

// savedState waits for the state of revision, which is written just after the link.
func (f *managerFixture) savedState(revision string) state {
	f.t.Helper()
	var saved state
	f.await("the state of "+revision, func() bool {
		var err error
		saved, err = readState(filepath.Join(f.root, ".manager", "alpha"), imageRepository("owner", "alpha"))
		if err != nil {
			f.t.Fatal(err)
		}
		return saved.Revision == revision
	})
	return saved
}

func (f *managerFixture) image(content, revision string) string {
	ref := imageRepository("owner", "alpha") + revision
	f.engine().save(f.engine().imagePath(ref), fakeImage{Content: content, Labels: labels("owner", "alpha", revision, "", "")})
	return ref
}

// leftover is what an earlier manager left: a container, its directory and, when it runs, its socket.
type leftover struct {
	id, revision        string
	owner, name, volume string
	config              string
	stopped             bool
}

func (f *managerFixture) leave(l leftover) string {
	f.t.Helper()
	fn := f.config.Function
	for _, value := range []struct {
		field    *string
		fallback string
	}{{&l.owner, fn.Owner}, {&l.name, fn.Name}, {&l.volume, fn.Volume}, {&l.config, configDigest(fn)}} {
		if *value.field == "" {
			*value.field = value.fallback
		}
	}
	ref := f.image(l.revision, l.revision)
	containerLabels := labels(l.owner, l.name, l.revision, l.id, l.config)
	containerLabels[volumeLabel] = l.volume
	container := fakeContainer{Name: "eb-fn-" + l.owner + "-" + l.name + "-" + l.id, Image: ref, Running: !l.stopped, Labels: containerLabels}
	f.engine().save(f.engine().containerPath(container.Name), container)
	if err := os.MkdirAll(filepath.Join(f.root, l.name, l.id), 0o700); err != nil {
		f.t.Fatal(err)
	}
	if !l.stopped {
		f.engine().write(f.engine().path("ready", l.id), []byte(l.name+"/"+l.id+"\n"))
		f.await("the leftover socket", func() bool { return socketAlive(filepath.Join(f.root, l.name, l.id, "f.sock")) })
	}
	return l.id + "/f.sock"
}

func (f *managerFixture) setLink(target string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Join(f.root, "alpha"), 0o700); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(f.root, "alpha", "active")); err != nil {
		f.t.Fatal(err)
	}
}

func (f *managerFixture) setState(value state) {
	f.t.Helper()
	directory := filepath.Join(f.root, ".manager", "alpha")
	if err := os.MkdirAll(directory, 0o700); err != nil {
		f.t.Fatal(err)
	}
	if err := writeState(directory, value); err != nil {
		f.t.Fatal(err)
	}
}

func (f *managerFixture) close(manager *Manager) {
	f.t.Helper()
	if err := manager.Close(); err != nil {
		f.t.Fatal(err)
	}
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return !errors.Is(err, os.ErrNotExist)
}

func TestManagerRestartsStoppedFunction(t *testing.T) {
	f := newManagerFixture(t)
	f.config.CallTimeout = time.Hour // a stopped container does not wait for it
	manager := f.start()
	first := f.awaitLink("")
	image := f.savedState("ok-1").Image
	f.kill(first)
	second := f.awaitLink(first)
	f.await("removal of the stopped container", func() bool { return f.removed(first) })
	if len(f.calls("build")) != 1 || f.containers()[versionID(second)].Image != image {
		t.Fatalf("builds = %q", f.calls("build"))
	}
	for _, want := range []string{"function stopped", "exitCode=137", "[REDACTED]"} {
		if !f.logged(want) {
			t.Errorf("logs do not contain %q: %s", want, f.logs.String())
		}
	}
	if f.logged("secret-value") {
		t.Fatal("secret in the logs")
	}

	// A container that is gone is started again too.
	if err := os.Remove(f.engine().containerPath(f.containers()[versionID(second)].Name)); err != nil {
		t.Fatal(err)
	}
	f.unmark(filepath.Join("ready", versionID(second)))
	f.awaitLink(second)
	f.awaitLog("function container is missing")
	f.close(manager)
}

func TestManagerReplacesStuckFunction(t *testing.T) {
	f := newManagerFixture(t)
	f.config.Function.ReadyTimeout = 2 * time.Second
	f.config.CallTimeout = 200 * time.Millisecond
	f.start()
	first := f.awaitLink("")
	stuck := time.Now()
	f.unmark(filepath.Join("ready", versionID(first))) // it runs, but refuses connections
	f.awaitLink(first)
	if elapsed := time.Since(stuck); elapsed < 2*time.Second {
		t.Fatalf("replaced after %s", elapsed)
	}
	if f.removed(first) {
		t.Fatal("running container removed before the call timeout")
	}
	f.await("removal of the stuck container", func() bool { return f.removed(first) })
	f.awaitLog("refuses connections")
}

func TestManagerRestartDuringBuild(t *testing.T) {
	f := newManagerFixture(t)
	f.start()
	first := f.awaitLink("")
	f.source.set("slow-2", nil)
	f.await("the slow build", func() bool { return len(f.calls("build")) == 2 })
	f.kill(first)
	second := f.awaitLink(first)
	if f.logged("revision=slow-2") {
		t.Fatal("the build ended too early")
	}
	f.touch("release")
	f.awaitLink(second)
	f.awaitLog("revision=slow-2")
}

func TestManagerRestartOvertakenByDeployment(t *testing.T) {
	f := newManagerFixture(t)
	f.start()
	first := f.awaitLink("")
	f.engine().write(f.engine().path("hold"), []byte("ok-1"))
	f.kill(first)
	f.await("the held restart", func() bool { return len(f.calls("run")) == 2 })
	f.source.set("ok-2", nil)
	second := f.awaitLink(first)
	f.touch("release")
	// The function directory keeps the link and the directory of the new version only.
	f.await("removal of the restarted version", func() bool {
		entries, err := os.ReadDir(filepath.Join(f.root, "alpha"))
		return err == nil && len(entries) == 2 && len(f.containers()) == 1 && len(f.calls("rm")) == 2
	})
	if f.link() != second || f.containers()[versionID(second)].Labels[revisionLabel] != "ok-2" {
		t.Fatalf("link = %q, containers = %v", f.link(), f.containers())
	}
}

func TestRestartWait(t *testing.T) {
	m := &Manager{cfg: ManagerConfig{restartDelay: time.Second}}
	for restarts, want := range []time.Duration{0, 1, 2, 4, 8, 16, 32, 60, 60} {
		m.restarts = restarts
		if got := m.restartWait(); got != want*time.Second {
			t.Errorf("restartWait after %d restarts = %s", restarts, got)
		}
	}
}

func TestManagerRestartBackoff(t *testing.T) {
	f := newManagerFixture(t)
	f.config.restartDelay = 100 * time.Millisecond
	f.start()
	target := f.awaitLink("")
	for _, minimum := range []time.Duration{0, 100, 200, 400} {
		killed := time.Now()
		f.kill(target)
		target = f.awaitLink(target)
		if elapsed := time.Since(killed); elapsed < minimum*time.Millisecond {
			t.Fatalf("restarted after %s, want at least %s", elapsed, minimum*time.Millisecond)
		}
	}
}

func TestManagerRestartBackoffResets(t *testing.T) {
	f := newManagerFixture(t)
	f.config.restartDelay, f.config.stableAfter = time.Hour, 500*time.Millisecond
	f.start()
	first := f.awaitLink("")
	f.kill(first)
	second := f.awaitLink(first)
	time.Sleep(f.config.stableAfter) // the version has to run this long
	f.kill(second)
	f.awaitLink(second)
}

func TestManagerRestartThatFails(t *testing.T) {
	f := newManagerFixture(t)
	f.config.restartDelay = 20 * time.Millisecond
	f.start()
	first := f.awaitLink("")
	f.touch("broken")
	f.kill(first)
	f.await("further attempts", func() bool { return len(f.calls("run")) >= 4 })
	f.awaitLog("function restart failed")
	if f.link() != first || f.logged("secret-value") {
		t.Fatalf("link = %q, logs: %s", f.link(), f.logs.String())
	}
	f.unmark("broken")
	f.awaitLink(first)
	if len(f.calls("build")) != 1 {
		t.Fatalf("builds = %q", f.calls("build"))
	}
}

func TestManagerRestartWithEngineDown(t *testing.T) {
	f := newManagerFixture(t)
	f.start()
	first := f.awaitLink("")
	f.touch("off")
	f.kill(first)
	inspections := func() int { return len(f.calls("container")) }
	f.await("further attempts", func() bool { return inspections() >= 3 })
	if f.link() != first || strings.Count(f.logs.String(), "engine does not answer") != 1 {
		t.Fatalf("logs: %s", f.logs.String())
	}
	f.unmark("off")
	f.awaitLink(first)
	f.awaitLog("exitCode=137")
}

func TestManagerRedeploysMissingImage(t *testing.T) {
	f := newManagerFixture(t)
	f.start()
	first := f.awaitLink("")
	if err := os.Remove(f.engine().imagePath(f.savedState("ok-1").Image)); err != nil {
		t.Fatal(err)
	}
	f.kill(first)
	f.awaitLink(first)
	if len(f.calls("build")) != 2 || !f.logged("image is missing") {
		t.Fatalf("builds = %q, logs: %s", f.calls("build"), f.logs.String())
	}
}

func TestManagerCloseDuringRestart(t *testing.T) {
	f := newManagerFixture(t)
	manager := f.start()
	first := f.awaitLink("")
	f.engine().write(f.engine().path("hold"), []byte("ok-1"))
	f.kill(first)
	f.await("the held restart", func() bool { return len(f.calls("run")) == 2 })
	closed := make(chan error, 1)
	go func() { closed <- manager.Close() }()
	<-manager.ctx.Done()
	f.touch("release")
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if containers := f.containers(); len(containers) != 0 || f.link() != "" {
		t.Fatalf("left %v, link %q", containers, f.link())
	}
	f.assertReleased()
}

func TestManagerAdoptsRunningVersion(t *testing.T) {
	f := newManagerFixture(t)
	f.source.set("", errors.New("source offline"))
	active := f.leave(leftover{id: "0000000a", revision: "ok-1"})
	f.setLink(active)
	manager := f.start()
	f.awaitLog("function version adopted")
	f.awaitPolls(2)
	f.savedState("ok-1")
	if f.link() != active || len(f.calls("build"))+len(f.calls("run")) != 0 {
		t.Fatalf("link = %q, runs = %q", f.link(), f.calls("run"))
	}
	f.close(manager)
	if !f.removed(active) {
		t.Fatal("Close left the adopted version")
	}
}

func TestManagerAdoptsChangedConfiguration(t *testing.T) {
	f := newManagerFixture(t)
	f.source.set("", errors.New("source offline"))
	f.config.CallTimeout = time.Second
	old := f.leave(leftover{id: "0000000a", revision: "ok-1", config: "old-configuration"})
	f.setLink(old)
	f.start()
	next := f.awaitLink(old)
	if f.removed(old) {
		t.Fatal("old version removed before the call timeout")
	}
	f.await("removal of the old version", func() bool { return f.removed(old) })
	if len(f.calls("build")) != 0 || f.containers()[versionID(next)].Labels[configLabel] != configDigest(f.config.Function) {
		t.Fatalf("builds = %q", f.calls("build"))
	}
}

func TestManagerInterruptedReplacement(t *testing.T) {
	for _, test := range []struct{ name, linked, other string }{
		{"before the link changed", "0000000a", "0000000b"},
		{"after the link changed", "0000000b", "0000000a"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newManagerFixture(t)
			f.source.set("", errors.New("source offline"))
			f.config.CallTimeout = time.Second
			linked := f.leave(leftover{id: test.linked, revision: "ok-" + test.linked})
			other := f.leave(leftover{id: test.other, revision: "ok-" + test.other})
			f.setLink(linked)
			f.start()
			f.awaitLog("function version adopted")
			if f.removed(other) {
				t.Fatal("running version removed before the call timeout")
			}
			f.await("removal of the other version", func() bool { return f.removed(other) })
			if f.link() != linked || f.removed(linked) || len(f.calls("run")) != 0 {
				t.Fatalf("link = %q, runs = %q", f.link(), f.calls("run"))
			}
		})
	}
}

func TestManagerStartsFromImageWithoutSource(t *testing.T) {
	for _, test := range []struct {
		name string
		link bool
	}{{"no container", false}, {"stopped container", true}} {
		t.Run(test.name, func(t *testing.T) {
			f := newManagerFixture(t)
			f.source.set("", errors.New("source offline"))
			f.setState(state{Revision: "ok-1", Image: f.image("ok-1", "ok-1"), Dockerfile: "Dockerfile"})
			old := ""
			if test.link {
				old = f.leave(leftover{id: "0000000a", revision: "ok-1", stopped: true})
				f.setLink(old)
			}
			f.start()
			f.awaitLog("function version active")
			if len(f.calls("build")) != 0 || (test.link && !f.removed(old)) {
				t.Fatalf("builds = %q", f.calls("build"))
			}
			// The source answers again, with the same revision: nothing changes.
			active := f.link()
			f.source.set("ok-1", nil)
			f.awaitPolls(2)
			if f.link() != active || len(f.calls("run")) != 1 {
				t.Fatalf("runs = %q", f.calls("run"))
			}
		})
	}
}

func TestManagerDeploysSourceWithoutRevisionAfterStartFromImage(t *testing.T) {
	f := newManagerFixture(t)
	f.config.Source = onceSource{f.source}
	f.setState(state{Revision: "ok-1", Image: f.image("ok-1", "ok-1"), Dockerfile: "Dockerfile"})
	f.start()
	f.await("the snapshot", func() bool { return f.source.count(&f.source.snapshots) == 1 })
	time.Sleep(10 * f.config.PollInterval) // there is nothing to await: no further snapshot may happen
	if f.source.count(&f.source.snapshots) != 1 || len(f.calls("run")) != 1 || len(f.calls("build")) != 0 {
		t.Fatalf("runs = %q", f.calls("run"))
	}
}

func TestManagerRebuildsForAnotherDockerfile(t *testing.T) {
	for _, adopted := range []bool{false, true} {
		t.Run(map[bool]string{false: "stopped", true: "adopted"}[adopted], func(t *testing.T) {
			f := newManagerFixture(t)
			f.setState(state{Revision: "ok-1", Image: f.image("ok-1", "other"), Dockerfile: "other.Dockerfile"})
			old := ""
			if adopted {
				old = f.leave(leftover{id: "0000000a", revision: "ok-1"})
				f.setLink(old)
			}
			f.start()
			f.await("the build", func() bool { return len(f.calls("build")) == 1 })
			f.await("the new version", func() bool { return f.link() != "" && f.link() != old })
			f.await("the state", func() bool { return f.savedState("ok-1").Dockerfile == "Dockerfile" })
			if len(f.calls("run")) != 1 {
				t.Fatalf("runs = %q", f.calls("run"))
			}
		})
	}
}

func TestManagerIgnoresInvalidState(t *testing.T) {
	for name, content := range map[string]string{
		"broken":        "{",
		"another image": `{"revision":"r","image":"alpine:3.25.1","dockerfile":"Dockerfile"}`,
		"empty":         "",
	} {
		t.Run(name, func(t *testing.T) {
			f := newManagerFixture(t)
			f.setState(state{})
			if err := os.WriteFile(filepath.Join(f.root, ".manager", "alpha", stateFile), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			f.start()
			f.awaitLink("")
			f.awaitLog("ignore function state")
			if len(f.calls("build")) != 1 {
				t.Fatalf("builds = %q", f.calls("build"))
			}
		})
	}
}

func TestManagerStateFile(t *testing.T) {
	f := newManagerFixture(t)
	f.config.Function.Env = map[string]string{"TOKEN": "secret-value"}
	manager := f.start()
	first := f.awaitLink("")
	image := f.savedState("ok-1").Image
	f.source.set("ok-2", nil)
	f.awaitLink(first)
	f.savedState("ok-2")
	f.close(manager)
	saved := f.savedState("ok-2") // it survives Close
	if saved.Revision != "ok-2" || saved.PreviousImage != image || saved.Image == image || saved.Dockerfile != "Dockerfile" {
		t.Fatalf("state = %+v", saved)
	}
	path := filepath.Join(f.root, ".manager", "alpha", stateFile)
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("state file: %v, %v", info, err)
	}
	data, err := os.ReadFile(path) //nolint:gosec // test directory
	if err != nil || !json.Valid(data) || strings.Contains(string(data), "secret-value") {
		t.Fatalf("state file holds %s, %v", data, err)
	}
	entries, err := filepath.Glob(filepath.Join(f.root, ".manager", "alpha", ".state-*"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary state files: %v, %v", entries, err)
	}

	// The next manager needs no build and no source.
	f.source.set("", errors.New("source offline"))
	builds := len(f.calls("build"))
	f.start()
	f.awaitLink("")
	if len(f.calls("build")) != builds {
		t.Fatalf("builds = %q", f.calls("build"))
	}
}

func TestManagerRemovesOnlyItsLeftovers(t *testing.T) {
	f := newManagerFixture(t)
	foreign := []leftover{
		{id: "00000001", revision: "r", owner: "other"},
		{id: "00000002", revision: "r", name: "beta"},
		{id: "00000003", revision: "r", volume: "other-volume"},
		{id: "not-a-version", revision: "r"},
	}
	for _, container := range foreign {
		f.leave(container)
	}
	stopped := f.leave(leftover{id: "0000000b", revision: "r", stopped: true})
	f.setState(state{Revision: "ok-1", Image: f.image("ok-1", "ok-1"), Dockerfile: "Dockerfile"})
	function := filepath.Join(f.root, "alpha")
	data := filepath.Join(f.root, ".manager", "alpha")
	leftovers := []string{filepath.Join(function, "0000000c"), filepath.Join(data, "snapshot-123"), filepath.Join(function, ".active-0000000d"), filepath.Join(data, ".state-9")}
	kept := []string{filepath.Join(function, "keep-me"), filepath.Join(data, "snapshot-old"), filepath.Join(function, "0000000e.bak"), filepath.Join(data, "repository-1")}
	for _, path := range append([]string{leftovers[0], leftovers[1]}, kept...) {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("x", leftovers[2]); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(leftovers[3], nil, 0o600); err != nil {
		t.Fatal(err)
	}
	f.setLink("0000000f/f.sock") // leads nowhere
	f.start()
	f.awaitLog("function version active")
	for _, path := range append(leftovers, filepath.Join(function, versionID(stopped))) {
		if exists(path) {
			t.Errorf("%s remains", path)
		}
	}
	for _, path := range kept {
		if !exists(path) {
			t.Errorf("%s removed", path)
		}
	}
	containers := f.containers()
	for _, container := range foreign {
		if _, ok := containers[container.id]; !ok {
			t.Errorf("container %+v removed", container)
		}
	}
}

func TestManagerRecoversWhenTheEngineAnswers(t *testing.T) {
	f := newManagerFixture(t)
	f.setLink("0000000f/f.sock")
	f.touch("off")
	f.start()
	f.await("further attempts", func() bool { return len(f.calls("ps")) >= 3 })
	if f.source.count(&f.source.revisions) != 0 || len(f.calls("build")) != 0 {
		t.Fatal("deployed before the recovery succeeded")
	}
	f.unmark("off")
	f.await("the new version", func() bool { return strings.HasSuffix(f.link(), "/f.sock") && f.link() != "0000000f/f.sock" })
}

func TestManagerCloseDuringRecovery(t *testing.T) {
	f := newManagerFixture(t)
	f.touch("off")
	manager := f.start()
	f.await("the first attempt", func() bool { return len(f.calls("ps")) >= 1 })
	f.close(manager)
	f.assertReleased()
}

// buildsOf counts the builds of one revision.
func (f *managerFixture) buildsOf(revision string) int {
	count := 0
	for _, call := range f.calls("build") {
		if strings.Contains(call, revisionLabel+"="+revision+" ") {
			count++
		}
	}
	return count
}

func TestManagerRetriesRejectedRevision(t *testing.T) {
	t.Run("until it succeeds", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{500 * time.Millisecond}
		f.start()
		first := f.awaitLink("")
		f.touch("flaky")
		started := time.Now()
		f.source.set("flaky-2", nil)
		f.awaitLog("revision rejected")
		f.unmark("flaky")
		f.awaitLink(first)
		if elapsed := time.Since(started); elapsed < 500*time.Millisecond || f.buildsOf("flaky-2") != 2 {
			t.Fatalf("retried after %s with %d builds", elapsed, f.buildsOf("flaky-2"))
		}
	})
	t.Run("until the attempts run out", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 60 * time.Millisecond}
		f.config.PollInterval = time.Hour // the retries do not wait for a poll
		f.source.set("fail-1", nil)
		f.start()
		f.awaitLog("no more attempts")
		time.Sleep(200 * time.Millisecond) // there is nothing to await: no further build may happen
		logs := f.logs.String()
		if f.buildsOf("fail-1") != 4 || strings.Count(logs, "revision rejected") != 1 ||
			strings.Count(logs, "failed again") != 3 {
			t.Fatalf("builds = %d, logs: %s", f.buildsOf("fail-1"), logs)
		}
	})
	t.Run("of a source without revisions", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{50 * time.Millisecond}
		f.config.Source = onceSource{f.source}
		f.source.set("fail-1", nil)
		f.start()
		f.awaitLog("no more attempts")
		time.Sleep(10 * f.config.PollInterval) // there is nothing to await: no further snapshot may happen
		if got := f.source.count(&f.source.snapshots); got != 2 {
			t.Fatalf("snapshots = %d", got)
		}
	})
	t.Run("that does not start", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{20 * time.Millisecond}
		f.config.Function.ReadyTimeout = 100 * time.Millisecond
		f.source.set("never-1", nil)
		f.start()
		f.awaitLog("no more attempts")
		if f.buildsOf("never-1") != 1 || len(f.calls("run")) != 2 {
			t.Fatalf("builds = %d, runs = %q", f.buildsOf("never-1"), f.calls("run"))
		}
	})
	t.Run("of the active revision with a new configuration", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{time.Hour}
		f.config.Function.ReadyTimeout = 100 * time.Millisecond
		f.source.set("never-1", nil)
		old := f.leave(leftover{id: "0000000a", revision: "never-1", config: "old-configuration"})
		f.setLink(old)
		f.start()
		f.awaitLog("revision rejected")
		f.awaitPolls(5)
		if len(f.calls("run")) != 1 || strings.Count(f.logs.String(), "revision rejected") != 1 || f.link() != old {
			t.Fatalf("link = %q, runs = %q", f.link(), f.calls("run"))
		}
	})
	t.Run("not after a newer one", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{200 * time.Millisecond}
		f.source.set("fail-1", nil)
		f.start()
		f.awaitLog("revision rejected")
		f.source.set("ok-2", nil)
		f.awaitLink("")
		time.Sleep(300 * time.Millisecond) // the retry of the older revision was due by now
		if f.buildsOf("fail-1") != 1 {
			t.Fatalf("builds = %q", f.calls("build"))
		}
	})
	t.Run("closed while it waits", func(t *testing.T) {
		f := newManagerFixture(t)
		f.config.retryDelays = []time.Duration{time.Hour}
		f.source.set("fail-1", nil)
		manager := f.start()
		f.awaitLog("revision rejected")
		f.close(manager)
		f.assertReleased()
	})
}

func TestManagerKeepsTwoImages(t *testing.T) {
	f := newManagerFixture(t)
	other := f.image("ok-used", "used")
	f.engine().save(f.engine().containerPath("someone"), fakeContainer{Name: "someone", Image: other, Labels: map[string]string{}})
	f.start()
	target := f.awaitLink("")
	for _, revision := range []string{"ok-2", "ok-3", "ok-4"} {
		f.source.set(revision, nil)
		target = f.awaitLink(target)
	}
	saved := f.savedState("ok-4")
	f.await("two images and the used one", func() bool { return len(f.engine().images()) == 3 })
	for _, ref := range []string{saved.Image, saved.PreviousImage, other} {
		if !exists(f.engine().imagePath(ref)) {
			t.Errorf("image %s removed", ref)
		}
	}
	f.awaitLog("remove function image") // the image in use stays
}

func TestUnusedImageReferences(t *testing.T) {
	keep := map[string]bool{"repo:kept": true}
	for _, test := range []struct {
		tags, want []string
	}{
		{nil, []string{"id"}},
		{[]string{"repo:old", "elsewhere:old"}, []string{"repo:old"}},
		{[]string{"repo:old", "repo:kept"}, nil},
		{[]string{"elsewhere:old"}, nil},
	} {
		got := unused(Image{ID: "id", Tags: test.tags}, "repo:", keep)
		if strings.Join(got, ",") != strings.Join(test.want, ",") {
			t.Errorf("unused(%q) = %q, want %q", test.tags, got, test.want)
		}
	}
}

func TestManagerSweepsUnconfiguredFunctions(t *testing.T) {
	f := newManagerFixture(t)
	f.config.sweepDelay = 100 * time.Millisecond
	for _, name := range []string{"gone", "held"} {
		f.leave(leftover{id: fmt.Sprintf("%08x", name[0]), revision: name, name: name})
		if err := os.MkdirAll(filepath.Join(f.root, ".manager", name, "repository-1"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	held, err := AcquireLock(f.root, "held")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Release() }()
	f.leave(leftover{id: "00000001", revision: "r", name: "theirs", owner: "other"})
	f.leave(leftover{id: "00000002", revision: "r", name: "elsewhere", volume: "other-volume"})
	image := func(name string) string {
		ref := imageRepository("owner", name) + "tag"
		f.engine().save(f.engine().imagePath(ref), fakeImage{Labels: labels("owner", name, "r", "", "")})
		return ref
	}
	gone, onlyImage, unknown, kept := image("gone"), image("image-only"), image("unknown"), image("held")
	if err := os.MkdirAll(filepath.Join(f.root, ".manager", "image-only"), 0o700); err != nil {
		t.Fatal(err)
	}
	manager := f.start()
	f.await("the sweep", func() bool { return strings.Count(f.logs.String(), "no longer configured") == 2 })
	for _, path := range []string{filepath.Join(f.root, "gone"), filepath.Join(f.root, ".manager", "gone", "repository-1"), f.engine().imagePath(gone), f.engine().imagePath(onlyImage)} {
		f.await("removal of "+path, func() bool { return !exists(path) })
	}
	for _, path := range []string{filepath.Join(f.root, ".manager", "gone", "lock"), filepath.Join(f.root, "held"), filepath.Join(f.root, ".manager", "held", "repository-1"), f.engine().imagePath(unknown), f.engine().imagePath(kept)} {
		if !exists(path) {
			t.Errorf("%s removed", path)
		}
	}
	left := map[string]bool{}
	for _, container := range f.engine().containers() {
		left[container.Labels[nameLabel]] = true
	}
	if left["gone"] || !left["held"] || !left["theirs"] || !left["elsewhere"] {
		t.Fatalf("containers left: %v", left)
	}
	lock, err := AcquireLock(f.root, "gone")
	if err != nil {
		t.Fatalf("sweep kept the lock: %v", err)
	}
	_ = lock.Release()

	// Another manager of the instance does not sweep while this one holds the sweep lock.
	if _, err := lockFile(filepath.Join(f.root, ".manager", sweepLockFile)); !errors.Is(err, errLockHeld) {
		t.Fatalf("sweep lock error = %v", err)
	}
	f.close(manager)
	file, err := lockFile(filepath.Join(f.root, ".manager", sweepLockFile))
	if err != nil {
		t.Fatal(err)
	}
	_ = unlockFile(file)
}

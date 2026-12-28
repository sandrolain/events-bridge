//go:build integration

package functionmanager

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/containerrun"
	"github.com/sandrolain/events-bridge/src/connectors"
)

const integrationSecret = "integration-secret-value"

func TestIntegrationFunctionRestrictions(t *testing.T) {
	docker := integrationDocker(t)
	ctx := t.Context()
	engine := Engine{Binary: docker}
	suffix := integrationSuffix(t)
	owner, name := "it-owner-"+suffix, "it-fn-"+suffix
	revision, id := "integration-"+suffix, "version-"+suffix
	volume, container := "eb-it-volume-"+suffix, "eb-it-container-"+suffix
	image := ""
	t.Cleanup(func() { _ = integrationDockerRun(docker, "image", "rm", "--force", image) })
	t.Cleanup(func() { _ = integrationDockerRun(docker, "volume", "rm", "--force", volume) })
	t.Cleanup(func() { _ = integrationDockerRun(docker, "rm", "--force", container) })

	buildDir := t.TempDir()
	write0600(t, filepath.Join(buildDir, "Dockerfile"), []byte("FROM alpine:3.25.1\nCOPY probe.sh data.txt /app/\nCMD [\"sh\",\"/app/probe.sh\"]\n"))
	write0600(t, filepath.Join(buildDir, "data.txt"), []byte("integration-data\n"))
	write0600(t, filepath.Join(buildDir, "probe.sh"), []byte(`#!/bin/sh
set +e
printf 'uid=%s\n' "$(id -u)"
printf 'data=%s\n' "$(cat /app/data.txt 2>/dev/null || echo denied)"
if touch /app/write-test 2>/dev/null; then rootfs=writeable; else rootfs=denied; fi
printf 'rootfs=%s\n' "$rootfs"
printf 'siblings=%s\n' "$(find /run/function -mindepth 1 -maxdepth 1 | wc -l | tr -d ' ')"
if touch /run/function/write-test 2>/dev/null; then socketdir=ok; else socketdir=denied; fi
printf 'socketdir=%s\n' "$socketdir"
printf 'caps=%s\n' "$(awk '/^CapEff:/ { print $2 }' /proc/self/status)"
printf 'nnp=%s\n' "$(awk '/^NoNewPrivs:/ { print $2 }' /proc/self/status)"
printf 'net=%s\n' "$(ls /sys/class/net | sort | paste -sd ',' -)"
printf 'mem=%s\n' "$(cat /sys/fs/cgroup/memory.max)"
printf 'pids=%s\n' "$(cat /sys/fs/cgroup/pids.max)"
if [ "$INTEGRATION_SECRET" = "integration-secret-value" ]; then secret=ok; else secret=denied; fi
printf 'secret=%s\n' "$secret"
printf 'done=1\n'
sleep 60
`))

	fn := Function{Owner: owner, Name: name, Dockerfile: "Dockerfile", Env: map[string]string{"INTEGRATION_SECRET": integrationSecret}, Network: "none", Memory: "64m", PidsLimit: 32, SocketDir: "/run/fn", BuildTimeout: time.Minute, ReadyTimeout: time.Minute, Volume: volume}
	if err := integrationDockerRun(docker, "volume", "create", volume); err != nil {
		t.Fatal(err)
	}
	if err := integrationDockerRun(docker, "run", "--rm", "--volume", volume+":/volume", "alpine:3.25.1", "sh", "-c", "mkdir -p /volume/"+name+"/"+id+" /volume/other && chown 1000:1000 /volume/"+name+"/"+id); err != nil {
		t.Fatal(err)
	}
	snapshot := connectors.BuildSnapshot{Directory: buildDir, Revision: revision}
	dockerfile, err := os.ReadFile(filepath.Join(buildDir, "Dockerfile")) //nolint:gosec // path is inside the isolated test directory
	if err != nil {
		t.Fatal(err)
	}
	dockerfileHash := sha256.Sum256(dockerfile)
	image = fmt.Sprintf("events-bridge-function/%s/%s:%s-%x", owner, name, revisionTag(revision), dockerfileHash[:4])
	image, err = BuildVersion(ctx, engine, fn, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	containerLabels := labels(owner, name, revision, id, configDigest(fn))
	if err := engine.Start(ctx, StartRequest{
		Name: container, Image: image, Labels: containerLabels,
		Env:    map[string]string{"INTEGRATION_SECRET": integrationSecret, "SOCKET": functionSocketPath},
		Policy: containerrun.Policy{Network: "none", ReadOnly: true, User: "1000:1000", PidsLimit: 32, Memory: "64m"},
		Volume: volume, VolumeSubpath: filepath.ToSlash(filepath.Join(name, id)), Target: "/run/function",
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(20 * time.Second)
	var logs string
	for time.Now().Before(deadline) {
		logs, err = engine.Logs(ctx, container, 100)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs, "done=1") {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !strings.Contains(logs, "done=1") {
		t.Fatalf("container did not finish probe within 20s; logs:\n%s", logs)
	}
	want := map[string]string{"uid": "1000", "data": "integration-data", "rootfs": "denied", "socketdir": "ok", "siblings": "0", "caps": "0000000000000000", "nnp": "1", "net": "lo", "mem": "67108864", "pids": "32", "secret": "ok"}
	got := make(map[string]string)
	for _, line := range strings.Split(logs, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if ok {
			got[key] = value
		}
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("probe %s = %q, want %q; logs:\n%s", key, got[key], value, logs)
		}
	}
	inspectOutput, err := exec.Command(docker, "container", "inspect", "--format", "{{json .Config.Labels}}", container).Output() //nolint:gosec // the test uses its own container name
	if err != nil {
		t.Fatalf("inspect labels: %v", err)
	}
	var gotLabels map[string]string
	if err := json.Unmarshal(inspectOutput, &gotLabels); err != nil {
		t.Fatalf("decode labels %q: %v", inspectOutput, err)
	}
	for key, value := range containerLabels {
		if gotLabels[key] != value {
			t.Errorf("label %q = %q, want %q", key, gotLabels[key], value)
		}
	}
	if _, exists := gotLabels["events-bridge.owner"]; exists {
		t.Error("container unexpectedly has events-bridge.owner label")
	}
	if err := engine.Stop(ctx, container, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := engine.Remove(ctx, container); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Inspect(ctx, container); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Inspect after Remove error = %v, want ErrNotFound", err)
	}
	if err := engine.Remove(ctx, container); err != nil {
		t.Fatalf("second Remove: %v", err)
	}
}

func TestIntegrationBuildFailure(t *testing.T) {
	docker := integrationDocker(t)
	engine := Engine{Binary: docker}
	suffix := integrationSuffix(t)
	dir := t.TempDir()
	write0600(t, filepath.Join(dir, "Dockerfile"), []byte("FROM alpine:3.25.1\nRUN echo build-marker && exit 7\n"))
	fn := Function{Owner: "it-owner-" + suffix, Name: "it-fn-" + suffix, Dockerfile: "Dockerfile", SocketDir: "/run/fn", BuildTimeout: time.Minute, ReadyTimeout: time.Minute, PidsLimit: 32}
	revision := "build-failure-" + suffix
	dockerfile, err := os.ReadFile(filepath.Join(dir, fn.Dockerfile)) //nolint:gosec // path is inside the isolated test directory
	if err != nil {
		t.Fatal(err)
	}
	dockerfileHash := sha256.Sum256(dockerfile)
	image := fmt.Sprintf("events-bridge-function/%s/%s:%s-%x", fn.Owner, fn.Name, revisionTag(revision), dockerfileHash[:4])
	t.Cleanup(func() { _ = integrationDockerRun(docker, "image", "rm", "--force", image) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	started := time.Now()
	_, err = BuildVersion(ctx, engine, fn, connectors.BuildSnapshot{Directory: dir, Revision: revision})
	if err == nil || !strings.Contains(err.Error(), "exit code: 7") {
		t.Fatalf("BuildVersion error = %v, want exit code: 7", err)
	}
	if time.Since(started) > time.Minute {
		t.Fatal("BuildVersion exceeded BuildTimeout")
	}
}

// TestIntegrationStartVersion needs to reach the sockets in the volume, so it runs in a container
// that mounts the volume FUNCTION_TEST_VOLUME at FUNCTION_TEST_SOCKET_DIR.
func TestIntegrationStartVersion(t *testing.T) {
	volume, socketDir := os.Getenv("FUNCTION_TEST_VOLUME"), os.Getenv("FUNCTION_TEST_SOCKET_DIR")
	if volume == "" || socketDir == "" {
		t.Skip("set FUNCTION_TEST_VOLUME and FUNCTION_TEST_SOCKET_DIR to test real sockets")
	}
	docker := integrationDocker(t)
	engine := Engine{Binary: docker}
	fn := Function{Owner: "it-" + integrationSuffix(t), Name: "fn", Dockerfile: "Dockerfile", Env: map[string]string{"INTEGRATION_SECRET": integrationSecret}, Memory: "64m", PidsLimit: 32, SocketDir: socketDir, Volume: volume, BuildTimeout: time.Minute, ReadyTimeout: 20 * time.Second}
	start := func(revision, code string) (Version, error) {
		dir := t.TempDir()
		write0600(t, filepath.Join(dir, "Dockerfile"), []byte("FROM python:3.12-slim\nCOPY main.py /\nCMD [\"python3\", \"/main.py\"]\n"))
		write0600(t, filepath.Join(dir, "main.py"), []byte(code))
		image, err := BuildVersion(t.Context(), engine, fn, connectors.BuildSnapshot{Directory: dir, Revision: revision})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = integrationDockerRun(docker, "image", "rm", "--force", image) })
		return StartVersion(t.Context(), engine, fn, image, revision)
	}

	version, err := start("good", "import os, socket, time\ns = socket.socket(socket.AF_UNIX)\ns.bind(os.environ['SOCKET'])\ns.listen()\ntime.sleep(60)\n")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = engine.Remove(context.Background(), version.Container)
		_ = os.RemoveAll(filepath.Dir(version.Socket))
	})
	if state, err := engine.Inspect(t.Context(), version.Container); err != nil || !state.Running {
		t.Fatalf("container state = %+v, err = %v", state, err)
	}

	_, err = start("bad", "import os, sys\nsys.exit('boom ' + os.environ['INTEGRATION_SECRET'])\n")
	if err == nil || !strings.Contains(err.Error(), "exit code 1") || !strings.Contains(err.Error(), "boom [REDACTED]") {
		t.Fatalf("StartVersion error = %v, want exit code and redacted log", err)
	}
	entries, err := os.ReadDir(filepath.Join(socketDir, fn.Name))
	if err != nil || len(entries) != 1 {
		t.Fatalf("version directories = %v, err = %v, want only the active one", entries, err)
	}
}

func integrationDocker(t *testing.T) string {
	t.Helper()
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("Docker CLI is not installed")
	}
	if output, err := exec.Command(docker, "info").CombinedOutput(); err != nil { //nolint:gosec // docker comes from PATH
		t.Skipf("Docker daemon is unavailable: %v: %s", err, output)
	}
	return docker
}

func integrationSuffix(t *testing.T) string {
	t.Helper()
	var bytes [6]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(bytes[:])
}

func write0600(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func integrationDockerRun(docker string, args ...string) error {
	output, err := exec.Command(docker, args...).CombinedOutput() //nolint:gosec // arguments come from the test
	if err != nil {
		return fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, output)
	}
	return nil
}

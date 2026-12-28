package functionmanager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
)

func validFunction(socketDir string) Function {
	return Function{Owner: "owner", Name: "alpha", Dockerfile: "Dockerfile", SocketDir: socketDir,
		Env: map[string]string{"VALUE": "secret-value"}, Network: "bridge", Memory: "128m", CPUs: "1.5",
		PidsLimit: 32, Volume: "function-data", BuildTimeout: time.Second, ReadyTimeout: time.Second}
}

func TestFunctionValidate(t *testing.T) {
	base := validFunction(filepath.Join(string(filepath.Separator), "s"))
	tests := []struct {
		name string
		edit func(*Function)
	}{
		{"owner", func(fn *Function) { fn.Owner = "Bad" }},
		{"name", func(fn *Function) { fn.Name = "../bad" }},
		{"socket relative", func(fn *Function) { fn.SocketDir = "relative" }},
		{"socket unclean", func(fn *Function) { fn.SocketDir = "/tmp/../tmp" }},
		{"build timeout", func(fn *Function) { fn.BuildTimeout = 0 }},
		{"ready timeout", func(fn *Function) { fn.ReadyTimeout = -time.Second }},
		{"pids", func(fn *Function) { fn.PidsLimit = 0 }},
		{"socket env", func(fn *Function) { fn.Env["SOCKET"] = "override" }},
		{"reserved env", func(fn *Function) { fn.Env["DOCKER_HOST"] = "tcp://other" }},
		{"socket length", func(fn *Function) { fn.SocketDir = "/" + strings.Repeat("x", 90) }},
		{"host network", func(fn *Function) { fn.Network = "host" }},
		{"container network", func(fn *Function) { fn.Network = "container:other" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fn := base
			fn.Env = map[string]string{"VALUE": "secret-value"}
			test.edit(&fn)
			if err := fn.Validate(); err == nil {
				t.Fatal("Validate() succeeded")
			}
		})
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("valid function rejected: %v", err)
	}
}

func TestBuildVersion(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "Dockerfile"), 0o600)
	buildArgs := filepath.Join(t.TempDir(), "build-args")
	cli := versionFakeCLI(t, "build-ok", buildArgs)
	engine := Engine{Binary: cli}
	fn := validFunction(filepath.Join(string(filepath.Separator), "s"))
	revision := "abcdef1234567890"
	image, err := BuildVersion(context.Background(), engine, fn, connectors.BuildSnapshot{Directory: dir, Revision: revision})
	if err != nil {
		t.Fatal(err)
	}
	dockerHash := sha256.Sum256([]byte("test"))
	want := fmt.Sprintf("events-bridge-function/owner/alpha:abcdef123456-%x", dockerHash[:4])
	if image != want {
		t.Fatalf("image = %q, want %q", image, want)
	}
	args, err := os.ReadFile(buildArgs) //nolint:gosec // path is inside the isolated test directory
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"events-bridge.function.owner=owner", "events-bridge.function.name=alpha", "events-bridge.function.revision=" + revision} {
		if !strings.Contains(string(args), expected) {
			t.Errorf("build args missing %q: %s", expected, args)
		}
	}

	failed := Engine{Binary: versionFakeCLI(t, "build-fail", "")}
	if _, err := BuildVersion(context.Background(), failed, fn, connectors.BuildSnapshot{Directory: dir, Revision: "r"}); err == nil {
		t.Fatal("BuildVersion() succeeded for failed build")
	}
}

func TestBuildVersionRevisionFallback(t *testing.T) {
	for _, revision := range []string{"revision", "abcdef12345g"} {
		got := revisionTag(revision)
		hash := sha256.Sum256([]byte(revision))
		if got != hex.EncodeToString(hash[:6]) {
			t.Errorf("revisionTag(%q) = %q", revision, got)
		}
	}
}

func TestStartVersion(t *testing.T) {
	root := shortSocketDir(t)
	fn := validFunction(root)
	recorder := filepath.Join(t.TempDir(), "args")
	fn.Env["ARG_RECORD"] = recorder
	cli := versionFakeCLI(t, "start-running", recorder)
	engine := Engine{Binary: cli}
	ready := make(chan net.Listener, 1)
	go func() {
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			matches, _ := filepath.Glob(filepath.Join(root, "alpha", "*"))
			if len(matches) == 1 {
				listener, err := net.Listen("unix", filepath.Join(matches[0], "f.sock"))
				if err == nil {
					ready <- listener
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		ready <- nil
	}()
	version, err := StartVersion(context.Background(), engine, fn, "image:tag", "revision-1")
	if err != nil {
		t.Fatal(err)
	}
	listener := <-ready
	if listener != nil {
		_ = listener.Close()
	}
	if version.ID == "" || version.Socket != filepath.Join(root, "alpha", version.ID, "f.sock") {
		t.Fatalf("unexpected version: %#v", version)
	}
	args, err := os.ReadFile(recorder) //nolint:gosec // path is inside the isolated test directory
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"--read-only", "--network=bridge", "--memory=128m", "--cpus=1.5", "--pids-limit=32", "--env SOCKET", "ENV_SOCKET=" + functionSocketPath, "events-bridge.function.owner=owner", "events-bridge.function.version=" + version.ID, "events-bridge.function.config="} {
		if !strings.Contains(string(args), expected) {
			t.Errorf("CLI args missing %q: %s", expected, args)
		}
	}
	if strings.Contains(string(args), "events-bridge.owner") {
		t.Fatal("forbidden events-bridge.owner label present")
	}
}

func TestStartVersionFailuresCleanupAndRedact(t *testing.T) {
	for _, mode := range []string{"start-running", "start-exited", "start-canceled"} {
		t.Run(mode, func(t *testing.T) {
			root := shortSocketDir(t)
			fn := validFunction(root)
			fn.Env["SHORT_SECRET"] = "secret"
			fn.ReadyTimeout = 35 * time.Millisecond
			if mode == "start-exited" {
				fn.ReadyTimeout = 5 * time.Second
			}
			record := filepath.Join(t.TempDir(), "args")
			engine := Engine{Binary: versionFakeCLI(t, mode, record)}
			ctx := context.Background()
			started := time.Now()
			if mode == "start-canceled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			_, err := StartVersion(ctx, engine, fn, "image", "rev")
			if err == nil || !strings.Contains(err.Error(), "last 20 container log lines") {
				t.Fatalf("StartVersion() error = %v", err)
			}
			if mode == "start-exited" && (!strings.Contains(err.Error(), "exit code 7") || time.Since(started) >= time.Second) {
				t.Fatalf("terminated container error = %v, elapsed = %s", err, time.Since(started))
			}
			if strings.Contains(err.Error(), "secret-value") {
				t.Fatal("error contains function environment secret")
			}
			if !strings.Contains(err.Error(), "[REDACTED]") {
				t.Fatalf("container log secret was not redacted: %v", err)
			}
			args, readErr := os.ReadFile(record) //nolint:gosec // path is inside the isolated test directory
			if readErr != nil || !strings.Contains(string(args), "rm --force --volumes") {
				t.Fatalf("failure did not remove container: args = %q, err = %v", args, readErr)
			}
			entries, readErr := os.ReadDir(filepath.Join(root, "alpha"))
			if readErr == nil && len(entries) != 0 {
				t.Fatalf("version directory was not removed: %v", entries)
			}
		})
	}
}

func shortSocketDir(t *testing.T) string {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "fn-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root
}

func versionFakeCLI(t *testing.T, mode, record string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "docker")
	state := `case "$1" in
build) printf '%s\n' "$*" > "` + record + `"; if [ "` + mode + `" = "build-fail" ]; then echo "build failed" >&2; exit 1; fi ;;
run) printf '%s ENV_SOCKET=%s\n' "$*" "$SOCKET" > "` + record + `"; echo container-id ;;
container) if [ "$2" = "inspect" ]; then if [ "` + mode + `" = "start-exited" ]; then printf '{"State":{"Running":false,"ExitCode":7},"Config":{"Labels":{}}}'; else printf '{"State":{"Running":true,"ExitCode":0},"Config":{"Labels":{}}}'; fi; fi ;;
logs) echo "failed with secret-value and secret" ;;
rm) printf '%s\n' "$*" >> "` + record + `"; exit 0 ;;
esac
`
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+state), 0o755); err != nil { //nolint:gosec // the test CLI must be executable
		t.Fatal(err)
	}
	return path
}

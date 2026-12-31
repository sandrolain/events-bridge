package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestNewRunnerValidatesWorkspaceWorkingDirectory(t *testing.T) {
	for _, value := range []string{"/tmp", "/workspace-other", "/workspace/../tmp"} {
		if _, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, WorkingDir: value}); err == nil {
			t.Errorf("NewRunner accepted workingDir %q", value)
		}
	}
	if _, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, WorkingDir: "/workspace/bin"}); err != nil {
		t.Fatalf("NewRunner rejected valid workingDir: %v", err)
	}
}

func TestDockerRunnerBindsAndPropagatesWorkspaceChanges(t *testing.T) {
	binary := fakeDocker(t, `#!/bin/sh
if [ "$1" = "--context" ]; then shift 2; fi
if [ "$1" = "rm" ]; then exit 0; fi
shift
while [ "$1" != "busybox" ]; do
  if [ "$1" = "--mount" ]; then mount="$2"; shift 2; else shift; fi
done
root="${mount#*source=}"
root="${root%%,*}"
rm -f "$root/tmp.txt"
mkdir -p "$root/build"
printf 'changed' > "$root/input.txt"
printf 'generated' > "$root/build/app"
mv "$root/build/app" "$root/build/result"
echo 'container log'
`)
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("tmp.txt", []byte("remove")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteFile("input.txt", []byte("old")); err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"sh", "-c", "true"}, DockerBinary: binary, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	data, err := w.ReadFile("build/result")
	if err != nil || string(data) != "generated" {
		t.Fatalf("bind-mounted file = %q, err=%v", data, err)
	}
	data, err = w.ReadFile("input.txt")
	if err != nil || string(data) != "changed" {
		t.Fatalf("modified file = %q, err=%v", data, err)
	}
	if _, err := w.ReadFile("tmp.txt"); err == nil {
		t.Fatal("deleted file remained in shared workspace")
	}
	metadata, err := msg.GetMetadata()
	if err != nil || metadata["docker.exit_code"] != "0" || metadata["docker.output"] != "container log\n" {
		t.Fatalf("Docker metadata = %v, err=%v", metadata, err)
	}
}

func TestDockerRunnerTimeoutAndCancellationRemoveContainer(t *testing.T) {
	for _, test := range []struct {
		name    string
		timeout time.Duration
		cancel  bool
	}{
		{name: "timeout", timeout: 20 * time.Millisecond},
		{name: "cancellation", timeout: time.Second, cancel: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "cleaned")
			binary := fakeDocker(t, "#!/bin/sh\nif [ \"$1\" = \"rm\" ]; then touch \""+marker+"\"; exit 0; fi\nexec sleep 2\n")
			w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			runner, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"sleep", "2"}, DockerBinary: binary, Timeout: test.timeout})
			if err != nil {
				t.Fatal(err)
			}
			msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
			msg.SetWorkspace(w)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if test.cancel {
				go func() { time.Sleep(20 * time.Millisecond); cancel() }()
			}
			if err := runner.Process(ctx, message.NewRunnerInput(msg)); err == nil {
				t.Fatal("Process() succeeded after timeout or cancellation")
			}
			if _, err := os.Stat(marker); err != nil {
				t.Fatalf("container cleanup marker: %v", err)
			}
		})
	}
}

func TestDockerRunnerCancellationWithDashboardCapturePreservesOutput(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "cleaned")
	binary := fakeDocker(t, "#!/bin/sh\nif [ \"$1\" = \"rm\" ]; then touch \""+marker+"\"; exit 0; fi\necho 'captured before cancel'\nexec sleep 2\n")
	workspaceDir, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer workspaceDir.Close()
	store, err := dashboard.OpenStore(config.DashboardConfig{
		DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"),
		Retention:    "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	runID, err := dashboard.NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRun(context.Background(), dashboard.Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	subscription, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	capture := dashboard.NewCapture(store, runID)
	runner, err := NewRunner(&RunnerConfig{
		Image: "busybox", Command: []string{"sleep", "2"}, DockerBinary: binary, Timeout: time.Second, CaptureOutput: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(workspaceDir)
	ctx, cancel := context.WithCancel(connectors.WithLogSink(context.Background(), captureSink{capture}))
	processDone := make(chan error, 1)
	go func() { processDone <- runner.Process(ctx, message.NewRunnerInput(msg)) }()
	select {
	case event := <-subscription.Events:
		if event.Data != "captured before cancel\n" {
			t.Fatalf("live captured event = %#v; want output before cancellation", event)
		}
		cancel()
	case processErr := <-processDone:
		t.Fatalf("Docker process exited before cancellation: %v", processErr)
	case <-time.After(time.Second):
		cancel()
		t.Fatal("dashboard did not stream Docker output before cancellation")
	}
	processErr := <-processDone
	if err := capture.Close(); err != nil {
		t.Fatalf("capture close failed: %v", err)
	}
	cancel()
	if !errors.Is(processErr, context.Canceled) {
		t.Fatalf("Process() error = %v; want context.Canceled", processErr)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("container cleanup marker: %v", err)
	}
	replay, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Cancel()
	if len(replay.Replay) != 1 || replay.Replay[0].Data != "captured before cancel\n" {
		t.Fatalf("captured output = %#v; want output written before cancellation", replay.Replay)
	}
}

func TestDockerRunnerReturnsCommandFailureAndCleansContainer(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "cleaned")
	binary := fakeDocker(t, "#!/bin/sh\nif [ \"$1\" = \"rm\" ]; then touch \""+marker+"\"; exit 0; fi\nif [ \"$1\" = \"--context\" ]; then shift 2; fi\nif [ \"$1\" = \"rm\" ]; then touch \""+marker+"\"; exit 0; fi\necho failure\nexit 7\n")
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	runner, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"false"}, DockerBinary: binary})
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
		t.Fatal("Process() succeeded after a nonzero container exit")
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("container cleanup marker: %v", err)
	}
}

func TestDockerOutputIsBounded(t *testing.T) {
	output := &boundedDockerOutput{limit: 3}
	if n, err := output.Write([]byte("abcdef")); n != 6 || err != nil {
		t.Fatalf("Write() = %d, %v", n, err)
	}
	if output.String() != "abc" || !output.truncated {
		t.Fatalf("output=%q truncated=%v", output.String(), output.truncated)
	}
}

// dockerFakePrelude logs every invocation, skips daemon selection flags and answers listings.
const dockerFakePrelude = `printf '%s\n' "$*" >> "${DOCKER_ARGS_LOG:-/dev/null}"
while [ "$1" = "--host" ] || [ "$1" = "--context" ]; do shift 2; done
if [ "$1" = "ps" ]; then printf '%s' "${DOCKER_OWNED_IDS:-}"; exit 0; fi
`

func fakeDocker(t *testing.T, script string) string {
	t.Helper()
	if rest, ok := strings.CutPrefix(script, "#!/bin/sh\n"); ok {
		script = "#!/bin/sh\n" + dockerFakePrelude + rest
	}
	path := filepath.Join(t.TempDir(), "docker-fake")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	// #nosec G302 -- fake Docker CLI fixture must be executable by the test.
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestNewRunnerRejectsImageOutsideAllowlist(t *testing.T) {
	cfg := &RunnerConfig{Image: "alpine", Command: []string{"true"}, DockerBinary: fakeDocker(t, "#!/bin/sh\nexit 0\n"), AllowedImages: []string{"busybox", "ghcr.io/testcontainers/*"}}
	if _, err := NewRunner(cfg); err == nil {
		t.Fatal("NewRunner accepted an image outside allowedImages")
	}
	cfg.Image = "ghcr.io/testcontainers/ryuk"
	if _, err := NewRunner(cfg); err != nil {
		t.Fatalf("NewRunner rejected an allowed image pattern: %v", err)
	}
}

func TestNewRunnerRemovesContainersOwnedByPreviousRun(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "args.log")
	t.Setenv("DOCKER_ARGS_LOG", argsLog)
	t.Setenv("DOCKER_OWNED_IDS", "old-1 old-2")
	binary := fakeDocker(t, "#!/bin/sh\nexit 0\n")
	if _, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, DockerHost: "tcp://docker-dind:2375", Owner: "bridge-a"}); err != nil {
		t.Fatal(err)
	}
	//nolint:gosec // The path is created inside this test's isolated temporary directory.
	data, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "--host tcp://docker-dind:2375 rm -f -v old-1 old-2") {
		t.Fatalf("startup calls = %q, want removal of the owned containers", data)
	}
}

func TestDockerRunnerAppliesOwnerLabelHostAndDaemonSocket(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "args.log")
	t.Setenv("DOCKER_ARGS_LOG", argsLog)
	binary := fakeDocker(t, "#!/bin/sh\nexit 0\n")
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	runner, err := NewRunner(&RunnerConfig{
		Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Timeout: 30 * time.Second,
		DockerHost: "tcp://docker-dind:2375", Owner: "bridge-a", MountDockerSocket: true, DaemonSocket: "/srv/dind/docker.sock",
	})
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	//nolint:gosec // The path is created inside this test's isolated temporary directory.
	data, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	log := string(data)
	for _, want := range []string{
		"--host tcp://docker-dind:2375 run --name events-bridge-",
		"--label events-bridge.owner=bridge-a",
		"source=/srv/dind/docker.sock,target=/var/run/docker.sock",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("docker calls = %q, want %q", log, want)
		}
	}
}

func TestDockerRunnerRejectsWorkspacePathThatBreaksMountOptions(t *testing.T) {
	root := filepath.Join(t.TempDir(), "a,b")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewTemp(root, workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	runner, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: fakeDocker(t, "#!/bin/sh\nexit 0\n"), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil || !strings.Contains(err.Error(), "comma") {
		t.Fatalf("Process() error = %v, want a comma rejection", err)
	}
}

// captureSink adapts a dashboard capture to the runner log sink used by the Docker runner.
type captureSink struct{ capture *dashboard.Capture }

func (s captureSink) Writer(stream string) io.Writer { return s.capture.Writer(stream) }

func TestBindMountArgsRejectsOptionInjection(t *testing.T) {
	if _, err := bindMountArgs("/tmp/work,readonly", "/workspace"); err == nil {
		t.Fatal("expected a comma in the source to be rejected")
	}
	if _, err := bindMountArgs("/tmp/work", "/workspace,bind-propagation=shared"); err == nil {
		t.Fatal("expected a comma in the target to be rejected")
	}
	if _, err := bindMountArgs("relative", "/workspace"); err == nil {
		t.Fatal("expected a relative source to be rejected")
	}
	args, err := bindMountArgs("/tmp/work", "/workspace")
	if err != nil || len(args) != 2 || args[1] != "type=bind,source=/tmp/work,target=/workspace" {
		t.Fatalf("unexpected mount args %v, %v", args, err)
	}
}

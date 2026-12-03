package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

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
	runner, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"sh", "-c", "true"}, DockerBinary: binary, Timeout: time.Second})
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

func fakeDocker(t *testing.T, script string) string {
	t.Helper()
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

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
	"github.com/stretchr/testify/require"
)

// writeRawDocker writes a fake Docker CLI without the default prelude, so the test controls every subcommand.
func writeRawDocker(t *testing.T, script string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "docker-fake")
	require.NoError(t, os.WriteFile(path, []byte(script), 0o600))
	// #nosec G302 -- fake Docker CLI fixture must be executable by the test.
	require.NoError(t, os.Chmod(path, 0o700))
	return path
}

func readArgsLog(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // The path is created inside this test's temporary directory.
	if os.IsNotExist(err) {
		return ""
	}
	require.NoError(t, err)
	return string(data)
}

func TestNewRunnerRemovesOwnedContainersOncePerProcess(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "args.log")
	t.Setenv("DOCKER_ARGS_LOG", argsLog)
	t.Setenv("DOCKER_OWNED_IDS", "old-1")
	binary := fakeDocker(t, "#!/bin/sh\nexit 0\n")
	cfg := func(owner string) *RunnerConfig {
		return &RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Owner: owner}
	}

	_, err := NewRunner(cfg("bridge-a"))
	require.NoError(t, err)
	require.Contains(t, readArgsLog(t, argsLog), "rm -f -v old-1")

	require.NoError(t, os.Remove(argsLog))
	_, err = NewRunner(cfg("bridge-a"))
	require.NoError(t, err)
	require.Empty(t, readArgsLog(t, argsLog), "a second NewRunner with the same owner ran Docker commands")

	_, err = NewRunner(cfg("bridge-b"))
	require.NoError(t, err)
	require.Contains(t, readArgsLog(t, argsLog), "--filter label=events-bridge.owner=bridge-b")
}

func TestNewRunnerWaitsForConcurrentCleanupWithoutRepeatingIt(t *testing.T) {
	dir := t.TempDir()
	argsLog := filepath.Join(dir, "args.log")
	marker := filepath.Join(dir, "cleaned")
	// The listing is slow, so the runners overlap with the cleanup in progress.
	binary := writeRawDocker(t, `#!/bin/sh
while [ "$1" = "--host" ] || [ "$1" = "--context" ]; do shift 2; done
case "$1" in
ps) sleep 0.3; printf 'old-1'; exit 0 ;;
rm) echo "$*" >> "$ARGS_LOG"; touch "$MARKER"; exit 0 ;;
esac
exit 0
`)
	t.Setenv("ARGS_LOG", argsLog)
	t.Setenv("MARKER", marker)

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// A runner returns only after the cleanup it overlapped has ended.
			cfg := &RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Owner: "bridge-concurrent"}
			if _, err := NewRunner(cfg); err != nil {
				errs <- err
				return
			}
			if _, err := os.Stat(marker); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 1, strings.Count(readArgsLog(t, argsLog), "rm -f -v old-1"), "cleanup ran more than once")
}

// After a failed cleanup, a container with the same owner can be a job of this process.
func TestNewRunnerDoesNotRetryFailedCleanup(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "args.log")
	binary := writeRawDocker(t, `#!/bin/sh
echo "$*" >> "$ARGS_LOG"
case "$1" in
ps) printf 'old-1' ;;
rm) exit 1 ;;
esac
`)
	t.Setenv("ARGS_LOG", argsLog)

	for range 2 {
		_, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Owner: "bridge-failed"})
		require.NoError(t, err)
	}
	require.Equal(t, 1, strings.Count(readArgsLog(t, argsLog), "rm -f -v old-1"))
}

// The cleanup must not stop running jobs of another pipeline with the same owner.
func TestNewRunnerCleanupLeavesRunningJobsOfOtherRunnersAlone(t *testing.T) {
	argsLog := filepath.Join(t.TempDir(), "args.log")
	t.Setenv("DOCKER_ARGS_LOG", argsLog)
	t.Setenv("DOCKER_OWNED_IDS", "job-of-other-pipeline")
	binary := fakeDocker(t, "#!/bin/sh\nexit 0\n")
	first, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Owner: "pipeline"})
	require.NoError(t, err)
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	require.NoError(t, err)
	defer w.Close()
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(w)
	require.NoError(t, first.Process(context.Background(), message.NewRunnerInput(msg)))

	require.NoError(t, os.Remove(argsLog))
	restarted, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Owner: "pipeline", Timeout: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, restarted)
	require.NotContains(t, readArgsLog(t, argsLog), "rm -f -v job-of-other-pipeline")
}

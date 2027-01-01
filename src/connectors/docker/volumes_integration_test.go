//go:build integration

package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
	"github.com/stretchr/testify/require"
)

var anonymousVolume = regexp.MustCompile(`[0-9a-f]{64}`)

func dockerOutput(t *testing.T, args ...string) string {
	t.Helper()
	output, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, output)
	return strings.TrimSpace(string(output))
}

func volumeExists(name string) bool {
	return exec.Command("docker", "volume", "inspect", name).Run() == nil
}

// volumeImage builds an image that declares the volume /data, and returns a name that is unique to the test.
func volumeImage(t *testing.T) string {
	t.Helper()
	if os.Getenv("EVENTS_BRIDGE_DOCKER_E2E") != "1" {
		t.Skip("set EVENTS_BRIDGE_DOCKER_E2E=1 to use the selected Docker daemon")
	}
	base := os.Getenv("EVENTS_BRIDGE_DOCKER_TEST_IMAGE")
	if base == "" {
		base = "alpine:3.23"
	}
	if output, err := exec.Command("docker", "image", "inspect", base).CombinedOutput(); err != nil {
		t.Skipf("Docker test image %q is not already available: %v: %s", base, err, output)
	}
	name, err := dockerContainerName()
	require.NoError(t, err)
	build := exec.Command("docker", "build", "-q", "-t", name, "-")
	build.Stdin = bytes.NewBufferString("FROM " + base + "\nVOLUME /data\n")
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	t.Cleanup(func() { _ = exec.Command("docker", "image", "rm", "-f", name).Run() })
	return name
}

func runVolumeJob(t *testing.T, ctx context.Context, cfg RunnerConfig, script string) (*workspace.Workspace, func() error) {
	t.Helper()
	cfg.Command, cfg.Timeout = []string{"sh", "-c", script}, time.Minute
	runner, err := NewRunner(&cfg)
	require.NoError(t, err)
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	input.SetWorkspace(w)
	return w, func() error { return runner.Process(ctx, message.NewRunnerInput(input)) }
}

func TestDockerRunnerRemovesAnonymousVolumesAndKeepsNamedOnes(t *testing.T) {
	image := volumeImage(t)
	const report = "grep ' /data ' /proc/self/mountinfo > mount.tmp; mv mount.tmp mount.txt; "
	for name, script := range map[string]string{"success": "true", "failure": "exit 3", "cancellation": "sleep 60"} {
		t.Run(name, func(t *testing.T) {
			named := image + "-" + name
			t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", named).Run() })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := RunnerConfig{Image: image, Owner: named, Volumes: []VolumeConfig{{Name: named, Target: "/cache"}}}
			w, run := runVolumeJob(t, ctx, cfg, report+script)
			done := make(chan error, 1)
			go func() { done <- run() }()
			if name == "cancellation" {
				require.Eventually(t, func() bool {
					_, err := os.Stat(filepath.Join(w.Dir(), "mount.txt"))
					return err == nil
				}, 30*time.Second, 50*time.Millisecond)
				cancel()
			}
			if err := <-done; name == "success" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			mount, err := os.ReadFile(filepath.Join(w.Dir(), "mount.txt"))
			require.NoError(t, err)
			anonymous := anonymousVolume.FindString(string(mount))
			require.NotEmpty(t, anonymous, "%s", mount)
			require.False(t, volumeExists(anonymous))
			require.True(t, volumeExists(named))
		})
	}
}

func TestDockerRunnerStartupRemovesVolumesOfLeftoverContainers(t *testing.T) {
	image := volumeImage(t)
	named := image + "-named"
	t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", named).Run() })
	id := dockerOutput(t, "create", "--label", "events-bridge.owner="+image, "--mount", "type=volume,source="+named+",target=/cache", image, "true")
	mounts := dockerOutput(t, "inspect", id, "--format", "{{range .Mounts}}{{.Name}} {{end}}")
	anonymous := anonymousVolume.FindString(mounts)
	require.NotEmpty(t, anonymous, mounts)

	_, err := NewRunner(&RunnerConfig{Image: image, Command: []string{"true"}, Owner: image})
	require.NoError(t, err)
	require.False(t, volumeExists(anonymous))
	require.True(t, volumeExists(named))
}

func TestDockerRunnerNamedVolumeKeepsDataBetweenRunners(t *testing.T) {
	image := volumeImage(t)
	named := image + "-cache"
	t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", named).Run() })
	cfg := RunnerConfig{Image: image, Owner: named, Volumes: []VolumeConfig{{Name: named, Target: "/cache"}}}
	_, write := runVolumeJob(t, context.Background(), cfg, "echo kept > /cache/entry")
	require.NoError(t, write())
	w, read := runVolumeJob(t, context.Background(), cfg, "cp /cache/entry result.txt")
	require.NoError(t, read())
	data, err := w.ReadFile("result.txt")
	require.NoError(t, err)
	require.Equal(t, "kept\n", string(data))
	require.Empty(t, dockerOutput(t, "ps", "-aq", "--filter", "label=events-bridge.owner="+named))
	require.True(t, volumeExists(named))
}

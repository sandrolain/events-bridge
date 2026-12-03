//go:build integration

package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestDockerRunnerContainerWorkspaceEndToEnd(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_DOCKER_E2E") != "1" {
		t.Skip("set EVENTS_BRIDGE_DOCKER_E2E=1 to use the selected Docker daemon")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("Docker CLI is not installed")
	}
	if output, err := exec.Command(docker, "info").CombinedOutput(); err != nil {
		t.Skipf("Docker daemon is unavailable: %v: %s", err, output)
	}
	image := os.Getenv("EVENTS_BRIDGE_DOCKER_TEST_IMAGE")
	if image == "" {
		image = "alpine:3.23"
	}
	if output, err := exec.Command(docker, "image", "inspect", image).CombinedOutput(); err != nil {
		t.Skipf("Docker test image %q is not already available: %v: %s", image, err, output)
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("input.txt", []byte("source")); err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(&RunnerConfig{
		Image:        image,
		Command:      []string{"sh", "-c", "cat input.txt > output.tmp && mv output.tmp result.txt && rm input.txt"},
		DockerBinary: docker,
		Timeout:      2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	input.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatal(err)
	}
	data, err := w.ReadFile("result.txt")
	if err != nil || string(data) != "source" {
		t.Fatalf("result.txt = %q, err=%v", data, err)
	}
	if _, err := w.ReadFile("input.txt"); err == nil {
		t.Fatal("deleted file remains in workspace")
	}
}

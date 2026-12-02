//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestACPContainerMCPWorkspaceEndToEnd(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_DOCKER_E2E") != "1" {
		t.Skip("set EVENTS_BRIDGE_DOCKER_E2E=1 to run the Docker-backed ACP/MCP end-to-end test")
	}
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skipf("Docker ACP integration test is unsupported on %s", runtime.GOOS)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	binary := os.Getenv("EVENTS_BRIDGE_DOCKER_BINARY")
	if binary == "" {
		binary = "docker"
	}
	binary, err := exec.LookPath(binary)
	if err != nil {
		t.Fatalf("resolve Docker CLI: %v", err)
	}
	env, err := acpEnvironment(os.Environ(), nil)
	if err != nil {
		t.Fatal(err)
	}
	contextName, err := resolveDockerContext(ctx, binary, os.Getenv("EVENTS_BRIDGE_DOCKER_CONTEXT"), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDockerDaemon(ctx, binary, contextName, env); err != nil {
		t.Fatal(err)
	}
	platform, err := resolveDockerPlatform(ctx, binary, contextName, env)
	if err != nil {
		t.Fatal(err)
	}
	image := buildACPFixtureImage(t, ctx, binary, contextName, platform, env)
	dockerLog := filepath.Join(t.TempDir(), "docker-run-stderr.log")
	dockerShim := buildDockerLogShim(t, binary, dockerLog)

	for _, test := range []struct {
		name       string
		prompt     string
		wantCancel bool
	}{
		{name: "mcp policy and patch", prompt: "complete fixture"},
		{name: "container cancellation", prompt: "cancel-fixture", wantCancel: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := os.WriteFile(dockerLog, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			var auditEvents = make(chan workspace.AuditEvent, 16)
			w, commit := newACPE2EWorkspace(t, auditEvents)
			defer w.Close()
			eventData := []byte{0x00, 0xff, 0x80}
			if err := w.SetEventData(eventData); err != nil {
				t.Fatal(err)
			}
			if err := w.SetPayload(eventData); err != nil {
				t.Fatal(err)
			}
			input := message.NewRunnerMessage(&e2eRunnerMessage{data: eventData, metadata: map[string]string{"source": "integration"}})
			input.SetWorkspace(w)
			runner, err := NewRunner(&RunnerConfig{
				DockerBinary:  dockerShim,
				DockerContext: contextName,
				Image:         image,
				GitHubToken:   "test-fixture-token",
				Prompt:        test.prompt,
				Timeout:       2 * time.Minute,
				MaxOutput:     64 << 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			processCtx, stop := context.WithCancel(ctx)
			defer stop()
			result := make(chan error, 1)
			go func() { result <- runner.Process(processCtx, message.NewRunnerInput(input)) }()

			if test.wantCancel {
				waitForAudit(t, auditEvents, workspace.Read)
				stop()
				if err := <-result; err == nil {
					t.Fatal("cancelled ACP turn unexpectedly succeeded")
				}
				assertNoFixtureContainer(t, ctx, binary, contextName, env, image)
				return
			}

			if err := <-result; err != nil {
				stderr, _ := os.ReadFile(dockerLog) // #nosec G304 -- path is created by this test beneath t.TempDir.
				t.Fatalf("ACP runner end-to-end turn failed: %v; Docker-attached agent stderr: %s", err, stderr)
			}
			data, err := input.GetData()
			if err != nil || string(data) != "transformed payload" {
				t.Fatalf("ACP output = %q, err %v; want transformed payload", data, err)
			}
			metadata, err := input.GetMetadata()
			if err != nil {
				t.Fatal(err)
			}
			if metadata["agent.output"] != "E2E fixture read and wrote the event workspace" {
				t.Fatalf("agent.output = %q; want fixture summary", metadata["agent.output"])
			}
			patch := metadata["agent.patch"]
			if !strings.Contains(patch, "+changed through ACP and MCP") {
				t.Fatalf("patch does not contain MCP write: %q", patch)
			}
			hash := sha256.Sum256([]byte(patch))
			if metadata["agent.patch_sha256"] != hex.EncodeToString(hash[:]) {
				t.Fatalf("patch digest = %q, want %x", metadata["agent.patch_sha256"], hash)
			}
			if metadata["agent.snapshot.commit"] != commit {
				t.Fatalf("patch snapshot commit = %q, want %q", metadata["agent.snapshot.commit"], commit)
			}
			assertAuditContains(t, auditEvents, workspace.List, workspace.Read, workspace.ReadEventData, workspace.ReadPayload, workspace.WritePayload, workspace.Write)
			assertNoFixtureContainer(t, ctx, binary, contextName, env, image)
		})
	}
}

func TestACPLocalProcessMCPWorkspaceEndToEnd(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skipf("local ACP integration test is unsupported on %s", runtime.GOOS)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	program := filepath.Join(t.TempDir(), "acp-fixture")
	build := exec.CommandContext(ctx, "go", "build", "-o", program, "./testdata/e2eagent") // #nosec G204 -- fixed Go build command and in-repository test package.
	build.Dir = filepath.Dir(mustCurrentFile(t))
	build.Env = os.Environ()
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build local ACP fixture: %v\n%s", err, output)
	}
	if err := os.Chmod(program, 0o700); err != nil { // #nosec G302 -- test fixture is launched as a local ACP child.
		t.Fatal(err)
	}

	for _, test := range []struct {
		name        string
		prompt      string
		wantCancel  bool
		payloadOnly bool
	}{
		{name: "MCP policy and patch", prompt: "complete fixture"},
		{name: "local child cancellation", prompt: "cancel-fixture", wantCancel: true},
		{name: "payload-only without Git snapshot", prompt: "complete fixture", payloadOnly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var auditEvents = make(chan workspace.AuditEvent, 16)
			var w *workspace.Workspace
			var commit string
			if test.payloadOnly {
				var err error
				w, err = workspace.NewTemp(t.TempDir(), workspace.Policy{
					ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxRead: 64 << 10, MaxWrite: 64 << 10,
				}, func(event workspace.AuditEvent) { auditEvents <- event })
				if err != nil {
					t.Fatal(err)
				}
			} else {
				w, commit = newACPE2EWorkspace(t, auditEvents)
			}
			defer w.Close()
			eventData := []byte{0x00, 0xff, 0x80}
			if err := w.SetEventData(eventData); err != nil {
				t.Fatal(err)
			}
			if err := w.SetPayload(eventData); err != nil {
				t.Fatal(err)
			}
			input := message.NewRunnerMessage(&e2eRunnerMessage{data: eventData, metadata: map[string]string{"source": "integration"}})
			input.SetWorkspace(w)
			runner, err := NewRunner(&RunnerConfig{
				Mode:         "local",
				Command:      program,
				Args:         []string{"--acp"},
				DockerBinary: "/path/that/must/not/be-used",
				Prompt:       test.prompt,
				Timeout:      60 * time.Second,
				MaxOutput:    64 << 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			processCtx, stop := context.WithCancel(ctx)
			defer stop()
			result := make(chan error, 1)
			go func() { result <- runner.Process(processCtx, message.NewRunnerInput(input)) }()

			if test.wantCancel {
				waitForAudit(t, auditEvents, workspace.Read)
				stop()
				if err := <-result; err == nil {
					t.Fatal("cancelled local ACP turn unexpectedly succeeded")
				}
				return
			}
			if err := <-result; err != nil {
				t.Fatalf("local ACP runner end-to-end turn failed: %v", err)
			}
			data, err := input.GetData()
			if err != nil || string(data) != "transformed payload" {
				t.Fatalf("local ACP output = %q, err %v; want transformed payload", data, err)
			}
			metadata, err := input.GetMetadata()
			if err != nil {
				t.Fatal(err)
			}
			if metadata["agent.output"] != "E2E fixture read and wrote the event workspace" {
				t.Fatalf("local agent.output = %q; want fixture summary", metadata["agent.output"])
			}
			if test.payloadOnly {
				if metadata["agent.patch"] != "" || metadata["agent.snapshot.commit"] != "" {
					t.Fatalf("payload-only run emitted Git metadata: %#v", metadata)
				}
			} else {
				patch := metadata["agent.patch"]
				if !strings.Contains(patch, "+changed through ACP and MCP") {
					t.Fatalf("local patch does not contain MCP write: %q", patch)
				}
				hash := sha256.Sum256([]byte(patch))
				if metadata["agent.patch_sha256"] != hex.EncodeToString(hash[:]) {
					t.Fatalf("local patch digest = %q, want %x", metadata["agent.patch_sha256"], hash)
				}
				if metadata["agent.snapshot.commit"] != commit {
					t.Fatalf("local snapshot commit = %q, want %q", metadata["agent.snapshot.commit"], commit)
				}
			}
			if test.payloadOnly {
				assertAuditContains(t, auditEvents, workspace.List, workspace.ReadEventData, workspace.ReadPayload, workspace.WritePayload)
			} else {
				assertAuditContains(t, auditEvents, workspace.List, workspace.Read, workspace.ReadEventData, workspace.ReadPayload, workspace.WritePayload, workspace.Write)
			}
		})
	}
}

func TestACPCopilotLocalModelE2E(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_COPILOT_E2E") != "1" {
		t.Skip("set EVENTS_BRIDGE_COPILOT_E2E=1 to run the live Copilot model test; this may use account quota")
	}
	model := os.Getenv("EVENTS_BRIDGE_COPILOT_MODEL")
	if model == "" {
		model = "MAI Code 2 Flash"
	}
	command := os.Getenv("EVENTS_BRIDGE_COPILOT_BINARY")
	if command == "" {
		command = "copilot"
	}
	command, err := exec.LookPath(command)
	if err != nil {
		t.Fatalf("resolve Copilot CLI: %v", err)
	}
	var auditEvents = make(chan workspace.AuditEvent, 16)
	w, commit := newACPE2EWorkspace(t, auditEvents)
	defer w.Close()
	eventData := []byte("write the requested result file")
	if err := w.SetEventData(eventData); err != nil {
		t.Fatal(err)
	}
	input := message.NewRunnerMessage(&e2eRunnerMessage{data: eventData, metadata: map[string]string{"source": "copilot-live-e2e"}})
	input.SetWorkspace(w)
	runner, err := NewRunner(&RunnerConfig{
		Mode:      "local",
		Command:   command,
		Model:     model,
		Prompt:    "Use only the event-artifacts MCP tools. List the event files, read input.txt, then write output.txt with exactly: verified by MAI Code 2 Flash. Do not use shell, local filesystem tools, or any other MCP server. Reply with a short confirmation.",
		Timeout:   4 * time.Minute,
		MaxOutput: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if err := runner.Process(ctx, message.NewRunnerInput(input)); err != nil {
		t.Fatalf("Copilot ACP model turn failed: %v", err)
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	patch := metadata["agent.patch"]
	if !strings.Contains(patch, "+verified by MAI Code 2 Flash") {
		t.Fatalf("Copilot patch does not contain requested MCP output: %q", patch)
	}
	hash := sha256.Sum256([]byte(patch))
	if metadata["agent.patch_sha256"] != hex.EncodeToString(hash[:]) {
		t.Fatalf("Copilot patch digest = %q, want %x", metadata["agent.patch_sha256"], hash)
	}
	if metadata["agent.snapshot.commit"] != commit {
		t.Fatalf("Copilot snapshot commit = %q, want %q", metadata["agent.snapshot.commit"], commit)
	}
	assertAuditContains(t, auditEvents, workspace.List, workspace.Read, workspace.Write)
}

func buildDockerLogShim(t *testing.T, dockerBinary, logPath string) string {
	t.Helper()
	shim := filepath.Join(t.TempDir(), "docker-log-shim")
	build := exec.Command("go", "build", "-o", shim, "./testdata/dockerlogshim") // #nosec G204 -- fixed Go build command and in-repository test package.
	build.Dir = filepath.Dir(mustCurrentFile(t))
	build.Env = os.Environ()
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Docker log shim: %v\n%s", err, output)
	}
	if err := os.Chmod(shim, 0o700); err != nil { // #nosec G302 -- test shim must be executable by the ACP runner.
		t.Fatal(err)
	}
	argsFile := shim + ".args"
	if err := os.WriteFile(argsFile, []byte(dockerBinary+"\n"+logPath), 0o600); err != nil { // #nosec G703 -- args path is derived from the generated shim path in t.TempDir.
		t.Fatal(err)
	}
	return shim
}

func buildACPFixtureImage(t *testing.T, ctx context.Context, binary, contextName, platform string, env []string) string {
	t.Helper()
	goarch := strings.TrimPrefix(platform, "linux/")
	dir := t.TempDir()
	program := filepath.Join(dir, "acp-fixture")
	build := exec.CommandContext(ctx, "go", "build", "-o", program, "./testdata/e2eagent") // #nosec G204 -- fixed Go build command and in-repository test package.
	build.Dir = filepath.Dir(mustCurrentFile(t))
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+goarch, "CGO_ENABLED=0")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build ACP fixture agent: %v\n%s", err, output)
	}
	dockerfile := filepath.Join(dir, "Dockerfile")
	if err := os.WriteFile(dockerfile, []byte("FROM scratch\nCOPY acp-fixture /usr/bin/copilot\nENV PATH=/usr/bin\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(program, 0o755); err != nil { // #nosec G302 -- the scratch container executes this test fixture.
		t.Fatal(err)
	}
	image := fmt.Sprintf("events-bridge-acp-e2e:%d", time.Now().UnixNano())
	if output, err := runDockerLocal(ctx, binary, env, "--context", contextName, "build", "--platform", platform, "--tag", image, dir); err != nil {
		t.Fatalf("build deterministic ACP fixture image: %v\n%s", err, output)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		if output, err := runDockerLocal(cleanupCtx, binary, env, "--context", contextName, "image", "rm", image); err != nil {
			t.Errorf("remove ACP fixture image: %v\n%s", err, output)
		}
	})
	return image
}

func mustCurrentFile(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve ACP integration test path")
	}
	return file
}

type e2eRunnerMessage struct {
	data     []byte
	metadata map[string]string
}

func (m *e2eRunnerMessage) GetID() []byte                           { return []byte("acp-e2e") }
func (m *e2eRunnerMessage) GetMetadata() (map[string]string, error) { return m.metadata, nil }
func (m *e2eRunnerMessage) GetData() ([]byte, error)                { return m.data, nil }
func (*e2eRunnerMessage) Ack(*message.ReplyData) error              { return nil }
func (*e2eRunnerMessage) Nak() error                                { return nil }

func newACPE2EWorkspace(t *testing.T, audit chan<- workspace.AuditEvent) (*workspace.Workspace, string) {
	t.Helper()
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	inputPath := filepath.Join(repositoryPath, "input.txt")
	if err := os.WriteFile(inputPath, []byte("snapshot input\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("input.txt"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("ACP integration baseline", &git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid"}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewGitSnapshot(t.Context(), t.TempDir(), "acp-e2e", repositoryPath, commit.String(), workspace.Policy{
		ReadPaths:  []string{"."},
		WritePaths: []string{"output.txt"},
	}, 1<<20, func(event workspace.AuditEvent) { audit <- event })
	if err != nil {
		t.Fatal(err)
	}
	return w, commit.String()
}

func waitForAudit(t *testing.T, events <-chan workspace.AuditEvent, operation workspace.Operation) {
	t.Helper()
	timer := time.NewTimer(45 * time.Second)
	defer timer.Stop()
	for {
		select {
		case event := <-events:
			if event.Operation == operation && event.Err == nil {
				return
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for workspace audit operation %q", operation)
		}
	}
}

func assertAuditContains(t *testing.T, events <-chan workspace.AuditEvent, operations ...workspace.Operation) {
	t.Helper()
	want := make(map[workspace.Operation]bool, len(operations))
	for _, operation := range operations {
		want[operation] = false
	}
	for len(want) > 0 {
		select {
		case event := <-events:
			if _, ok := want[event.Operation]; ok && event.Err == nil {
				delete(want, event.Operation)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("missing successful workspace audit operations: %v", want)
		}
	}
}

func assertNoFixtureContainer(t *testing.T, ctx context.Context, binary, contextName string, env []string, image string) {
	t.Helper()
	output, err := runDockerLocal(ctx, binary, env, "--context", contextName, "ps", "--all", "--quiet", "--filter", "ancestor="+image)
	if err != nil {
		t.Fatalf("list ACP fixture containers: %v", err)
	}
	if strings.TrimSpace(string(output)) != "" {
		t.Fatalf("ACP fixture container remains after attempt: %s", output)
	}
}

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestACPRunnerConfigRejectsInvalidInputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  any
		want string
	}{
		{name: "wrong config type", cfg: struct{}{}, want: "invalid config type"},
		{name: "missing prompt", cfg: &RunnerConfig{}, want: "prompt is required"},
		{name: "invalid output mode", cfg: &RunnerConfig{Prompt: "run", OutputMode: "summary"}, want: "unsupported ACP output mode"},
		{name: "invalid execution mode", cfg: &RunnerConfig{Prompt: "run", Mode: "host"}, want: "unsupported ACP execution mode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewRunner(tc.cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewRunner error = %v; want containing %q", err, tc.want)
			}
		})
	}
}

func TestACPFileClientToolCallbacksEnforcePolicy(t *testing.T) {
	client := &fileClient{}
	ctx := context.Background()
	if _, err := client.ReadTextFile(ctx, acp.ReadTextFileRequest{}); err == nil || !strings.Contains(err.Error(), "filesystem callbacks are disabled") {
		t.Fatalf("ReadTextFile error = %v", err)
	}
	if _, err := client.WriteTextFile(ctx, acp.WriteTextFileRequest{}); err == nil || !strings.Contains(err.Error(), "filesystem callbacks are disabled") {
		t.Fatalf("WriteTextFile error = %v", err)
	}
	if _, err := client.CreateTerminal(ctx, acp.CreateTerminalRequest{}); err == nil || !strings.Contains(err.Error(), "terminal access is disabled") {
		t.Fatalf("CreateTerminal error = %v", err)
	}
	if _, err := client.KillTerminal(ctx, acp.KillTerminalRequest{}); err == nil || !strings.Contains(err.Error(), "terminal access is disabled") {
		t.Fatalf("KillTerminal error = %v", err)
	}
	if _, err := client.TerminalOutput(ctx, acp.TerminalOutputRequest{}); err == nil || !strings.Contains(err.Error(), "terminal access is disabled") {
		t.Fatalf("TerminalOutput error = %v", err)
	}
	if _, err := client.ReleaseTerminal(ctx, acp.ReleaseTerminalRequest{}); err == nil || !strings.Contains(err.Error(), "terminal access is disabled") {
		t.Fatalf("ReleaseTerminal error = %v", err)
	}
	if _, err := client.WaitForTerminalExit(ctx, acp.WaitForTerminalExitRequest{}); err == nil || !strings.Contains(err.Error(), "terminal access is disabled") {
		t.Fatalf("WaitForTerminalExit error = %v", err)
	}
	if _, err := client.CreateElicitation(ctx, acp.CreateElicitationRequest{}); err == nil || !strings.Contains(err.Error(), "elicitation is disabled") {
		t.Fatalf("CreateElicitation error = %v", err)
	}
	if err := client.CompleteElicitation(ctx, acp.CompleteElicitationNotification{}); err == nil || !strings.Contains(err.Error(), "elicitation is disabled") {
		t.Fatalf("CompleteElicitation error = %v", err)
	}
	permission, err := client.RequestPermission(ctx, acp.RequestPermissionRequest{})
	if err != nil || permission.Outcome.Cancelled == nil {
		t.Fatalf("RequestPermission = %#v, %v; want cancellation", permission, err)
	}
}

func TestACPFileClientAccumulatesOnlyAgentTextAndKeepsLimitError(t *testing.T) {
	client := &fileClient{output: limitedBuffer{limit: 5}}
	for _, update := range []acp.SessionNotification{
		{},
		{Update: acp.SessionUpdate{AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{Content: acp.ContentBlock{}}}},
		{Update: acp.SessionUpdate{AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{Content: acp.TextBlock("abc")}}},
	} {
		if err := client.SessionUpdate(context.Background(), update); err != nil {
			t.Fatalf("SessionUpdate = %v", err)
		}
	}
	if !reflect.DeepEqual(client.output.Bytes(), []byte("abc")) {
		t.Fatalf("output = %q; want abc", client.output.Bytes())
	}
	if err := client.SessionUpdate(context.Background(), acp.SessionNotification{Update: acp.SessionUpdate{AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{Content: acp.TextBlock("def")}}}); err == nil {
		t.Fatal("oversized agent response was accepted")
	}
	if client.output.Err() == nil || !strings.Contains(client.output.Err().Error(), "exceeds 5 bytes") {
		t.Fatalf("stored output error = %v", client.output.Err())
	}
}

func TestACPEnvironmentFiltersParentAndSortsOverrides(t *testing.T) {
	env, err := acpEnvironment([]string{"PATH=/bin", "GH_TOKEN=parent-secret", "HOME=/home/test", "BROKEN", "LANG=en"}, map[string]string{"GH_TOKEN": "child-secret", "APPDATA": "/app"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"APPDATA=/app", "GH_TOKEN=child-secret", "HOME=/home/test", "LANG=en", "PATH=/bin"}
	if !reflect.DeepEqual(env, want) {
		t.Fatalf("environment = %#v; want %#v", env, want)
	}
	for _, invalid := range []map[string]string{{"BAD=KEY": "value"}, {"GOOD": "bad\x00value"}} {
		if _, err := acpEnvironment(nil, invalid); err == nil {
			t.Fatalf("invalid override %#v was accepted", invalid)
		}
	}
}

func TestACPDescribeModelOptionsIsDeterministic(t *testing.T) {
	options := acp.SessionConfigSelectOptions{
		Ungrouped: (*acp.SessionConfigSelectOptionsUngrouped)(&[]acp.SessionConfigSelectOption{{Value: "z", Name: "Zulu"}}),
		Grouped:   (*acp.SessionConfigSelectOptionsGrouped)(&[]acp.SessionConfigSelectGroup{{Name: "group", Options: []acp.SessionConfigSelectOption{{Value: "a", Name: "Alpha"}}}}),
	}
	if got, want := describeModelOptions(options), "a (Alpha), z (Zulu)"; got != want {
		t.Fatalf("describeModelOptions = %q; want %q", got, want)
	}
}

func TestACPSetSessionModelReportsUnavailableSelection(t *testing.T) {
	options := []acp.SessionConfigOption{{
		Select: &acp.SessionConfigOptionSelect{Id: "model", Options: acp.SessionConfigSelectOptions{
			Ungrouped: (*acp.SessionConfigSelectOptionsUngrouped)(&[]acp.SessionConfigSelectOption{{Value: "small", Name: "Small model"}}),
		}},
	}}
	if err := setSessionModel(context.Background(), nil, "session-1", options, "missing"); err == nil || !strings.Contains(err.Error(), "does not offer model") {
		t.Fatalf("setSessionModel error = %v; want unavailable-model error", err)
	}
	if err := setSessionModel(context.Background(), nil, "session-1", []acp.SessionConfigOption{{Select: &acp.SessionConfigOptionSelect{Id: "mode"}}}, "small"); err == nil || !strings.Contains(err.Error(), "does not expose a model selection") {
		t.Fatalf("setSessionModel error = %v; want missing-model-selector error", err)
	}
}

func TestACPRunnerProcessRejectsCancelledContextAndMissingWorkspace(t *testing.T) {
	runner := &ACPRunner{cfg: &RunnerConfig{Timeout: time.Second}}
	input := message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter(nil, nil)))
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runner.Process(cancelled, input); !errors.Is(err, context.Canceled) {
		t.Fatalf("Process with cancelled context = %v; want context.Canceled", err)
	}
	if err := runner.Process(context.Background(), input); err == nil || !strings.Contains(err.Error(), "requires an attached workspace") {
		t.Fatalf("Process without workspace = %v; want workspace error", err)
	}
}

// buildACPFixtureProgram builds the fake ACP agent of testdata/e2eagent and returns its path.
func buildACPFixtureProgram(t *testing.T) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "acp-fixture")
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve ACP test source path")
	}
	build := exec.Command("go", "build", "-o", program, "./testdata/e2eagent") // #nosec G204 -- fixed Go build of an in-repository test package.
	build.Dir = filepath.Dir(sourceFile)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build fake ACP agent: %v\n%s", err, output)
	}
	if err := os.Chmod(program, 0o700); err != nil { // #nosec G302 -- the fixture must be executable.
		t.Fatal(err)
	}
	return program
}

// TestACPRunnerPromptOmitsCredentialMetadata runs the fake agent with credential metadata on the
// event; the agent fails the prompt if the credential value reaches it.
func TestACPRunnerPromptOmitsCredentialMetadata(t *testing.T) {
	program := buildACPFixtureProgram(t)
	w, _ := newACPE2EWorkspace(t, make(chan workspace.AuditEvent, 16))
	defer w.Close()
	original := []byte{0x00, 0xff, 0x80}
	if err := w.SetEventData(original); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload(original); err != nil {
		t.Fatal(err)
	}
	inputMessage := message.NewRunnerMessage(testutil.NewAdapter(original, map[string]string{
		"source":        "fixture",
		"Authorization": "Bearer caller-secret",
	}))
	inputMessage.SetData(original)
	inputMessage.SetWorkspace(w)
	runner, err := NewRunner(&RunnerConfig{
		Mode: acpModeLocal, Command: program, Args: []string{"--acp"}, Prompt: "complete fixture",
		Timeout: 30 * time.Second, MaxOutput: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	if err := runner.Process(t.Context(), message.NewRunnerInput(inputMessage)); err != nil {
		t.Fatalf("Process with local fake agent: %v", err)
	}
}

func TestACPRunnerLocalFakeAgentUpdatesBinaryPayload(t *testing.T) {
	program := buildACPFixtureProgram(t)
	w, _ := newACPE2EWorkspace(t, make(chan workspace.AuditEvent, 16))
	defer w.Close()
	original := []byte{0x00, 0xff, 0x80}
	if err := w.SetEventData(original); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload(original); err != nil {
		t.Fatal(err)
	}
	inputMessage := message.NewRunnerMessage(testutil.NewAdapter(original, map[string]string{"source": "fixture"}))
	inputMessage.SetData(original)
	inputMessage.SetWorkspace(w)
	runner, err := NewRunner(&RunnerConfig{
		Mode: acpModeLocal, Command: program, Args: []string{"--acp"}, Prompt: "complete fixture",
		Timeout: 30 * time.Second, MaxOutput: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	if err := runner.Process(t.Context(), message.NewRunnerInput(inputMessage)); err != nil {
		t.Fatalf("Process with local fake agent: %v", err)
	}
	got, err := inputMessage.GetData()
	if err != nil || string(got) != "transformed payload" {
		t.Fatalf("pipeline payload = %q, %v; want transformed payload", got, err)
	}
	metadata, err := inputMessage.GetMetadata()
	if err != nil || metadata["agent.output"] != "E2E fixture read and wrote the event workspace" {
		t.Fatalf("agent metadata = %#v, %v", metadata, err)
	}
}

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

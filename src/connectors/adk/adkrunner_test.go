package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/workspace"
)

type sourceMessage struct {
	data     []byte
	metadata map[string]string
}

func (m *sourceMessage) GetID() []byte                           { return []byte("event-1") }
func (m *sourceMessage) GetMetadata() (map[string]string, error) { return m.metadata, nil }
func (m *sourceMessage) GetData() ([]byte, error)                { return m.data, nil }
func (m *sourceMessage) Ack(*message.ReplyData) error            { return nil }
func (m *sourceMessage) Nak() error                              { return nil }

func TestNewRunnerValidatesConfiguration(t *testing.T) {
	for _, cfg := range []*RunnerConfig{
		{},
		{Model: "model", Instruction: "work", API: "unknown"},
	} {
		if _, err := NewRunner(cfg); err == nil {
			t.Fatalf("NewRunner(%+v) succeeded; want configuration error", cfg)
		}
	}
}

func TestProcessUsesWorkspaceToolAndReturnsPatch(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1/chat/completions" {
			http.Error(w, "unexpected path", http.StatusNotFound)
			return
		}
		requestBody, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if strings.Contains(string(requestBody), "test-key") {
			http.Error(w, "API key leaked into model request body", http.StatusBadRequest)
			return
		}
		var body map[string]any
		if err := json.Unmarshal(requestBody, &body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if requests == 1 {
			tools, ok := body["tools"].([]any)
			if !ok || len(tools) != 2 {
				http.Error(w, "expected only workspace tools", http.StatusBadRequest)
				return
			}
			_, _ = fmt.Fprint(w, `{"id":"c1","object":"chat.completion","model":"test-model","choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"write_file","arguments":"{\"path\":\"result.txt\",\"content\":\"changed\"}"}}]}}]}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"id":"c2","object":"chat.completion","model":"test-model","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"updated result.txt"}}]}`)
	}))
	defer server.Close()

	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "result.txt"), []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("result.txt"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("test base", &git.CommitOptions{Author: &object.Signature{
		Name: "Test", Email: "test@example.invalid",
	}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewGitSnapshot(t.Context(), t.TempDir(), "test-repo", repositoryPath, commit.String(), workspace.Policy{
		ReadPaths:  []string{"."},
		WritePaths: []string{"."},
	}, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	input := message.NewRunnerMessage(&sourceMessage{data: []byte("please update result.txt"), metadata: map[string]string{"source": "test"}})
	input.SetWorkspace(w)
	runner, err := NewRunner(&RunnerConfig{
		Model:          "test-model",
		APIKey:         "test-key",
		APIURL:         server.URL + "/v1",
		API:            "chat_completions",
		Instruction:    "Update requested files.",
		MaxOutputBytes: 1024,
		MaxPatchBytes:  4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	got, err := input.GetData()
	if err != nil || string(got) != "updated result.txt" {
		t.Fatalf("output = %q, %v; want agent response", got, err)
	}
	file, err := w.ReadFile("result.txt")
	if err != nil || string(file) != "changed" {
		t.Fatalf("workspace file = %q, %v; want changed", file, err)
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(metadata["agent.patch"], "+changed") || metadata["agent.patch_sha256"] == "" {
		t.Fatalf("patch metadata missing: %#v", metadata)
	}
	if requests != 2 {
		t.Fatalf("OpenAI requests = %d; want tool call and final response", requests)
	}
}

func TestProcessRequiresWorkspace(t *testing.T) {
	runner, err := NewRunner(&RunnerConfig{Model: "m", Instruction: "work"})
	if err != nil {
		t.Fatal(err)
	}
	input := message.NewRunnerMessage(&sourceMessage{data: []byte("event")})
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err == nil || !strings.Contains(err.Error(), "workspace") {
		t.Fatalf("Process() error = %v; want missing workspace error", err)
	}
}

func TestWorkspaceWriteToolEnforcesWriteAllowlist(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{WritePaths: []string{"allowed"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := writeWorkspaceFile(w, writeFileArgs{Path: "denied/secret.txt", Content: "no"}); !errors.Is(err, workspace.ErrDenied) {
		t.Fatalf("writeWorkspaceFile() error = %v; want policy denial", err)
	}
	if _, err := os.Stat(filepath.Join(w.Dir(), "denied", "secret.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("denied file stat error = %v; want no file", err)
	}
}

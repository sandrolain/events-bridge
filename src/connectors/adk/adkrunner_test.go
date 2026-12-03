package main

import (
	"bytes"
	"context"
	"encoding/base64"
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
	var payloadURI string
	updatedPayload := []byte{0xfe, 0x00, 0x81, 'x'}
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
		if strings.Contains(string(requestBody), "\uFFFD") {
			http.Error(w, "non-UTF-8 event data was converted into prompt text", http.StatusBadRequest)
			return
		}
		var body map[string]any
		if err := json.Unmarshal(requestBody, &body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if requests == 1 {
			tools, ok := body["tools"].([]any)
			if !ok || len(tools) != 5 {
				http.Error(w, "expected only workspace tools", http.StatusBadRequest)
				return
			}
			_, _ = fmt.Fprintf(w, `{"id":"c1","object":"chat.completion","model":"test-model","choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"write_file","arguments":"{\"path\":\"result.txt\",\"content\":\"changed\"}"}},{"id":"call_2","type":"function","function":{"name":"write_event_payload","arguments":"{\"uri\":\"%s\",\"encoding\":\"base64\",\"data\":\"%s\"}"}}]}}]}`, payloadURI, base64.StdEncoding.EncodeToString(updatedPayload))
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
	eventPayload := []byte{0x00, 0xff, 0x80}
	if err := w.SetEventData(eventPayload); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload(eventPayload); err != nil {
		t.Fatal(err)
	}
	payloadURI = w.EventPayloadURI()
	input := message.NewRunnerMessage(&sourceMessage{data: eventPayload, metadata: map[string]string{"source": "test"}})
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
	if err != nil || !bytes.Equal(got, updatedPayload) {
		t.Fatalf("output = %v, %v; want transformed payload %v", got, err, updatedPayload)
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
	if metadata["agent.output"] != "updated result.txt" {
		t.Fatalf("agent.output metadata = %q; want response summary", metadata["agent.output"])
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

func TestProcessSupportsPayloadOnlyWorkspaceWithoutPatchMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"c1","object":"chat.completion","model":"test-model","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"processed event payload"}}]}`)
	}))
	defer server.Close()

	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 32, MaxWrite: 32}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetPayload([]byte("source payload")); err != nil {
		t.Fatal(err)
	}
	input := message.NewRunnerMessage(&sourceMessage{data: []byte("source payload"), metadata: map[string]string{"source": "kafka"}})
	input.SetWorkspace(w)
	runner, err := NewRunner(&RunnerConfig{
		Model: "test-model", APIKey: "test-key", APIURL: server.URL + "/v1", API: "chat_completions",
		Instruction: "Process the payload.", MaxOutputBytes: 1024, MaxPatchBytes: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatalf("Process() without Git snapshot: %v", err)
	}
	data, err := input.GetData()
	if err != nil || string(data) != "processed event payload" {
		t.Fatalf("RunnerInput data = %q, %v; want legacy agent response", data, err)
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if metadata["agent.output"] != "processed event payload" || metadata["agent.patch"] != "" || metadata["agent.snapshot.commit"] != "" {
		t.Fatalf("payload-only metadata = %#v; want output and no Git metadata", metadata)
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

func TestReadWorkspaceEventDataPreservesBinaryBytes(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 16}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	payload := []byte{0x00, 0xff, 0x80}
	if err := w.SetEventData(payload); err != nil {
		t.Fatal(err)
	}

	got, err := readWorkspaceEventData(w, readEventDataArgs{URI: w.EventDataURI()})
	if err != nil {
		t.Fatal(err)
	}
	if got.URI != w.EventDataURI() || got.Encoding != "base64" || got.Data != base64.StdEncoding.EncodeToString(payload) {
		t.Fatalf("read event data result = %+v; want exact base64 representation", got)
	}
}

func TestReadWorkspaceEventDataRejectsOtherURI(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 16}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if _, err := readWorkspaceEventData(w, readEventDataArgs{URI: "event://snapshot/file"}); err == nil {
		t.Fatal("readWorkspaceEventData() error = nil; want rejection of non-payload URI")
	}
}

func TestWorkspacePayloadToolsPreserveBinaryAndPropagateWrites(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 32, MaxWrite: 32}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	original := []byte{0x00, 0xff, 0x80}
	if err := w.SetPayload(original); err != nil {
		t.Fatal(err)
	}
	read, err := readWorkspacePayload(w, readEventPayloadArgs{URI: w.EventPayloadURI()})
	if err != nil || read.Encoding != "base64" || read.Data != base64.StdEncoding.EncodeToString(original) {
		t.Fatalf("readWorkspacePayload() = %+v, %v; want exact base64", read, err)
	}
	replacement := []byte{0xfe, 0x00, 0x81, 'x'}
	written, err := writeWorkspacePayload(w, writeEventPayloadArgs{
		URI: w.EventPayloadURI(), Encoding: "base64", Data: base64.StdEncoding.EncodeToString(replacement),
	})
	if err != nil || !written.Written || !w.PayloadModified() {
		t.Fatalf("writeWorkspacePayload() = %+v, %v; want successful payload write", written, err)
	}
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || !bytes.Equal(got, replacement) {
		t.Fatalf("updated payload = %v, %v; want %v", got, err, replacement)
	}
	if _, err := writeWorkspacePayload(w, writeEventPayloadArgs{URI: w.EventPayloadURI(), Encoding: "utf8", Data: "text"}); err == nil {
		t.Fatal("writeWorkspacePayload() accepted a non-base64 encoding")
	}
}

func TestFinalizeADKOutputExplicitMode(t *testing.T) {
	initial := []byte("transformed payload")
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 64, MaxWrite: 64}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetPayload(initial); err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(&sourceMessage{data: initial})
	msg.SetData(initial)
	msg.SetWorkspace(w)
	response := []byte("agent summary")
	if err := finalizeADKOutput(context.Background(), w, message.NewRunnerInput(msg), response, 1024, "explicit"); err != nil {
		t.Fatal(err)
	}
	_, got, err := msg.GetMetadataAndData()
	if err != nil || !bytes.Equal(got, initial) {
		t.Fatalf("explicit mode payload = %q, err=%v", got, err)
	}
	metadata, err := msg.GetMetadata()
	if err != nil || metadata["agent.output"] != string(response) {
		t.Fatalf("agent.output metadata = %v, err=%v", metadata, err)
	}
}

func TestFinalizeADKOutputPropagatesAcceptedPayloadBeyondReadLimit(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 2, MaxWrite: 16}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetEventData([]byte("original source")); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("old")); err != nil {
		t.Fatal(err)
	}
	written := []byte{0x00, 0xff, 0x80, 'x'}
	if err := w.WritePayload(w.EventPayloadURI(), written); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadPayload(w.EventPayloadURI()); err == nil {
		t.Fatal("tool payload read ignored MaxRead")
	}
	msg := message.NewRunnerMessage(&sourceMessage{data: []byte("old")})
	msg.SetData([]byte("old"))
	msg.SetWorkspace(w)
	if err := finalizeADKOutput(context.Background(), w, message.NewRunnerInput(msg), []byte("summary"), 1024, "explicit"); err != nil {
		t.Fatal(err)
	}
	got, err := msg.GetData()
	if err != nil || !bytes.Equal(got, written) {
		t.Fatalf("propagated payload = %v, err=%v; want accepted bytes %v", got, err, written)
	}
}

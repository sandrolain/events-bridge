package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

func buildExternalSample(t *testing.T) string {
	t.Helper()
	moduleDir := filepath.Join("..", "..", "..", "examples", "external-plugin")
	tempDir := t.TempDir()
	modfile := filepath.Join(tempDir, "sample.mod")
	for _, name := range []string{"go.mod", "go.sum"} {
		data, err := os.ReadFile(filepath.Join(moduleDir, name)) // #nosec G304 -- fixed file names
		if err != nil {
			t.Fatalf("read sample %s: %v", name, err)
		}
		destination := filepath.Join(tempDir, "sample."+strings.TrimPrefix(name, "go."))
		if err := os.WriteFile(destination, data, 0o600); err != nil { // #nosec G703 -- test temporary directory
			t.Fatalf("copy sample %s: %v", name, err)
		}
	}

	output := filepath.Join(tempDir, "external-plugin")
	build := exec.Command("go", "build", "-modfile="+modfile, "-mod=mod", "-o", output, ".") // #nosec G204 -- fixed command, test paths
	build.Dir = moduleDir
	if result, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build external sample: %v\n%s", err, result)
	}

	list := exec.Command("go", "list", "-deps", "-modfile="+modfile, "-mod=mod", ".") // #nosec G204 -- fixed command, test paths
	list.Dir = moduleDir
	dependencies, err := list.CombinedOutput()
	if err != nil {
		t.Fatalf("list external sample dependencies: %v\n%s", err, dependencies)
	}
	if bytes.Contains(dependencies, []byte("github.com/sandrolain/events-bridge/src/")) {
		t.Fatal("external sample depends on an internal events-bridge package")
	}
	return output
}

func TestExternalSamplePlugin(t *testing.T) {
	execPath := buildExternalSample(t)
	name := "external-sample-" + sanitizeName(t.Name())

	sourceConfig := &SourceConfig{
		Plugin: newPluginConfig(execPath, name),
		Config: map[string]string{"interval": "10ms"},
	}
	sourceAny, err := NewSource(sourceConfig)
	if err != nil {
		t.Fatalf("NewSource error: %v", err)
	}
	source := sourceAny.(*PluginSource)
	runnerAny, err := NewRunner(&RunnerConfig{Plugin: newPluginConfig(execPath, name), Timeout: 2 * time.Second})
	if err != nil {
		_ = source.Close()
		t.Fatalf("NewRunner error: %v", err)
	}
	runner := runnerAny.(*PluginRunner)
	defer func() {
		if err := runner.Close(); err != nil {
			t.Errorf("Runner Close error: %v", err)
		}
		if err := source.Close(); err != nil {
			t.Errorf("Source Close error: %v", err)
		}
	}()

	events, err := source.Produce(context.Background(), 2)
	if err != nil {
		t.Fatalf("Produce error: %v", err)
	}
	first, second := receiveSampleEvent(t, events), receiveSampleEvent(t, events)
	firstID, secondID := first.GetID(), second.GetID()
	if len(firstID) != 16 || len(secondID) != 16 {
		t.Fatalf("expected 16-byte IDs, got %d and %d", len(firstID), len(secondID))
	}
	if bytes.Equal(firstID, secondID) {
		t.Fatal("sample emitted duplicate IDs")
	}
	checkSampleEvent(t, first, 1)
	checkSampleEvent(t, second, 2)

	if err := runner.Process(context.Background(), message.NewRunnerInput(first)); err != nil {
		t.Fatalf("Runner.Process error: %v", err)
	}
	processedData, err := first.GetData()
	if err != nil {
		t.Fatalf("read processed data: %v", err)
	}
	if want := `{"SEQUENCE":1}`; string(processedData) != want {
		t.Fatalf("processed payload = %q, want %q", processedData, want)
	}
	metadata, err := first.GetMetadata()
	if err != nil {
		t.Fatalf("read processed metadata: %v", err)
	}
	if metadata["sequence"] != "1" || metadata["processed-by"] != "external-plugin" {
		t.Fatalf("unexpected processed metadata: %#v", metadata)
	}
	if err := first.AckSource(false); err != nil {
		t.Fatalf("ACK first event: %v", err)
	}
	if err := second.Nak(); err != nil {
		t.Fatalf("NAK second event: %v", err)
	}
}

func receiveSampleEvent(t *testing.T, events <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case event, ok := <-events:
		if !ok || event == nil {
			t.Fatal("sample source closed before emitting expected event")
		}
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for sample event")
		return nil
	}
}

func checkSampleEvent(t *testing.T, event *message.RunnerMessage, sequence int) {
	t.Helper()
	metadata, err := event.GetMetadata()
	if err != nil {
		t.Fatalf("read source metadata: %v", err)
	}
	if metadata["sequence"] != fmt.Sprint(sequence) {
		t.Fatalf("source sequence metadata = %#v, want %d", metadata, sequence)
	}
	data, err := event.GetData()
	if err != nil {
		t.Fatalf("read source payload: %v", err)
	}
	if want := fmt.Sprintf(`{"sequence":%d}`, sequence); string(data) != want {
		t.Fatalf("source payload = %q, want %q", data, want)
	}
}

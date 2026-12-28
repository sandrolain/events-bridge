package main

import (
	"context"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

// Test for CLI Runner functions (0% coverage)
func TestCLIRunner(t *testing.T) {
	// Test NewRunnerConfig
	cfg := NewRunnerConfig()
	runnerCfg, ok := cfg.(*RunnerConfig)
	if !ok {
		t.Fatal("NewRunnerConfig should return *RunnerConfig")
	}
	if runnerCfg == nil {
		t.Fatal("NewRunnerConfig should not return nil")
	}

	// Test NewRunner with valid config
	runnerCfg.Command = "echo"
	runnerCfg.Args = []string{"test"}
	runnerCfg.Timeout = 5 * time.Second
	runnerCfg.Format = "evbf"

	runner, err := NewRunner(runnerCfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}

	// Test Close (skip Process test as it requires specific input format)
	err = runner.Close()
	if err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

// mockSourceMessage implements SourceMessage for testing
type mockSourceMessage struct {
	id       []byte
	metadata map[string]string
	data     []byte
}

func (m *mockSourceMessage) GetID() []byte {
	return m.id
}

func (m *mockSourceMessage) GetMetadata() (map[string]string, error) {
	return m.metadata, nil
}

func (m *mockSourceMessage) GetData() ([]byte, error) {
	return m.data, nil
}

func (m *mockSourceMessage) Ack(data *message.Reply) error {
	return nil
}

func (m *mockSourceMessage) Nak() error {
	return nil
}

func TestCLIRunnerProcess(t *testing.T) {
	// Test successful process with cat command
	runnerCfg := &RunnerConfig{
		Command:  "sh",
		Args:     []string{"-c", "cat >&3"},
		UseShell: true,
		Timeout:  5 * time.Second,
		Format:   "evbf",
	}

	runner, err := NewRunner(runnerCfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Logf("failed to close runner: %v", err)
		}
	}()

	originalMeta := map[string]string{"key1": "value1", "key2": "value2"}
	originalData := []byte("test data")

	mockSource := &mockSourceMessage{
		id:       []byte("test-id"),
		metadata: originalMeta,
		data:     originalData,
	}

	msg := message.NewRunnerMessage(mockSource)

	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf("Process error: %v", err)
	}

	resultMeta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf("GetMetadata error: %v", err)
	}

	if len(resultMeta) != len(originalMeta) {
		t.Fatalf("Metadata length mismatch: expected %d, got %d", len(originalMeta), len(resultMeta))
	}

	for k, v := range originalMeta {
		if resultMeta[k] != v {
			t.Fatalf("Metadata mismatch for key %s: expected %s, got %s", k, v, resultMeta[k])
		}
	}

	resultData, err := msg.GetData()
	if err != nil {
		t.Fatalf("GetData error: %v", err)
	}

	if string(resultData) != string(originalData) {
		t.Fatalf("Data mismatch: expected %s, got %s", string(originalData), string(resultData))
	}
}

func TestCLIRunnerProcessError(t *testing.T) {
	// Test process with failing command
	runnerCfg := &RunnerConfig{
		Command: "false", // Command that always fails
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(runnerCfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Logf("failed to close runner: %v", err)
		}
	}()

	originalMeta := map[string]string{"key": "value"}
	originalData := []byte("data")

	mockSource := &mockSourceMessage{
		id:       []byte("test-id"),
		metadata: originalMeta,
		data:     originalData,
	}

	msg := message.NewRunnerMessage(mockSource)

	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil {
		t.Fatal("Expected error from failing command, but got none")
	}
}

func TestCLIRunnerProcessDecodeError(t *testing.T) {
	// Test process with command that produces invalid output
	runnerCfg := &RunnerConfig{
		Command: "echo", // echo will output the input as text, not binary frame
		Args:    []string{"invalid output"},
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(runnerCfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Logf("failed to close runner: %v", err)
		}
	}()

	originalMeta := map[string]string{"key": "value"}
	originalData := []byte("data")

	mockSource := &mockSourceMessage{
		id:       []byte("test-id"),
		metadata: originalMeta,
		data:     originalData,
	}

	msg := message.NewRunnerMessage(mockSource)

	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil {
		t.Fatal("Expected decode error, but got none")
	}
}

func TestCLIRunnerReadsResponseFromFDThreeOnly(t *testing.T) {
	// stdout noise is logged, never decoded as the response; the response comes from fd 3.
	runnerCfg := &RunnerConfig{
		Command:  "sh",
		Args:     []string{"-c", "echo not-a-response; echo warning >&2; cat >&3"},
		UseShell: true,
		Timeout:  5 * time.Second,
		Format:   "evbf",
	}

	runner, err := NewRunner(runnerCfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	defer func() { _ = runner.Close() }()

	mockSource := &mockSourceMessage{
		id:       []byte("test-id"),
		metadata: map[string]string{"key": "value"},
		data:     []byte("payload"),
	}
	msg := message.NewRunnerMessage(mockSource)

	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf("Process error: %v", err)
	}
	data, err := msg.GetData()
	if err != nil {
		t.Fatalf("GetData error: %v", err)
	}
	if string(data) != "payload" {
		t.Fatalf("Data mismatch: expected payload, got %q", data)
	}
}

func TestCLIRunnerRejectsOversizedResponse(t *testing.T) {
	runnerCfg := &RunnerConfig{
		Command:        "sh",
		Args:           []string{"-c", "head -c 4096 /dev/zero >&3"},
		UseShell:       true,
		Timeout:        5 * time.Second,
		Format:         "evbf",
		MaxOutputBytes: 1024,
	}

	runner, err := NewRunner(runnerCfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	defer func() { _ = runner.Close() }()

	msg := message.NewRunnerMessage(&mockSourceMessage{id: []byte("id"), metadata: map[string]string{}, data: []byte("x")})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
		t.Fatal("expected an output limit error")
	}
}

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

const (
	errMsgUnexpectedError = "unexpected error: %v"
	errMsgExpectedError   = "expected error, got nil"
	testWasmFile          = "testrunner.wasm"
	msgErrClosingRunner   = "error closing runner: %v"
	msgProcessReturnedNil = "Process returned nil result"
	msgErrGettingMetadata = "error getting metadata: %v"
	testMsgID             = "test-id"
	testMsgData           = "test data"
	msgExpectedNilRunner  = "expected nil runner on error"
	errMsgCreateRunner    = "failed to create runner: %v"
	errMsgProcessReturned = "process returned error: %v"
)

var sharedRunner *WasmRunner

// getSharedRunner returns the shared runner instance (panics if not initialized)
func getSharedRunner() *WasmRunner {
	if sharedRunner == nil {
		panic("sharedRunner not initialized")
	}
	return sharedRunner
}

func TestMain(m *testing.M) {
	if err := ensureWasmTestAssets(); err != nil {
		fmt.Fprintf(os.Stderr, "SKIP wasm tests: %v (run task build-wasm-test-assets)\n", err)
		os.Exit(0)
	}
	// Initialize a shared runner for tests that only need default config
	cfg := &RunnerConfig{
		Path:    getTestAssetPath("testrunner.wasm"),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}
	r, err := NewRunner(cfg)
	if err != nil {
		panic(err)
	}
	var ok bool
	sharedRunner, ok = r.(*WasmRunner)
	if !ok {
		panic("failed to cast runner to WasmRunner")
	}

	code := m.Run()

	// Close shared runner once after all tests
	if sharedRunner != nil {
		if err := sharedRunner.Close(); err != nil {
			// Just log to stderr since we're in test cleanup
			// nolint:errcheck // Ignore write errors during cleanup
			fmt.Fprintf(os.Stderr, "failed to close shared runner: %v\n", err)
		}
	}
	os.Exit(code)
}

// getTestAssetPath returns the absolute path to a test asset
func getTestAssetPath(filename string) string {
	return filepath.Join("testassets", filename)
}

// createTestMessage creates a simple test message
func createTestMessage() *message.RunnerMessage {
	stub := testutil.NewAdapter([]byte(testMsgData), map[string]string{
		"source": "test",
		"type":   "test-message",
	})
	stub.ID = []byte(testMsgID)
	return message.NewRunnerMessage(stub)
}

func TestNewRunnerConfig(t *testing.T) {
	t.Parallel()

	cfg := NewRunnerConfig()
	if cfg == nil {
		t.Fatal("NewRunnerConfig returned nil")
	}

	_, ok := cfg.(*RunnerConfig)
	if !ok {
		t.Fatalf("NewRunnerConfig returned wrong type: %T", cfg)
	}
}

func TestNewRunnerSuccess(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Errorf(msgErrClosingRunner, err)
		}
	}()

	if runner == nil {
		t.Fatal("NewRunner returned nil runner")
	}

	wasmRunner, ok := runner.(*WasmRunner)
	if !ok {
		t.Fatalf("NewRunner returned wrong type: %T", runner)
	}

	if wasmRunner.cfg.Path != cfg.Path {
		t.Errorf("expected path %s, got %s", cfg.Path, wasmRunner.cfg.Path)
	}

	if wasmRunner.timeout != cfg.Timeout {
		t.Errorf("expected timeout %v, got %v", cfg.Timeout, wasmRunner.timeout)
	}
}

func TestNewRunnerInvalidConfigType(t *testing.T) {
	t.Parallel()

	cfg := "invalid config type"

	runner, err := NewRunner(cfg)
	if err == nil {
		t.Fatal(errMsgExpectedError)
	}
	if runner != nil {
		t.Error(msgExpectedNilRunner)
	}
}

func TestNewRunnerFileNotFound(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    "nonexistent.wasm",
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err == nil {
		t.Fatal(errMsgExpectedError)
	}
	if runner != nil {
		t.Error(msgExpectedNilRunner)
	}
}

func TestNewRunnerInvalidWasmFile(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath("Makefile"), // Not a WASM file
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err == nil {
		t.Fatal(errMsgExpectedError)
	}
	if runner != nil {
		t.Error(msgExpectedNilRunner)
	}
}

func TestProcessSuccess(t *testing.T) {
	t.Parallel()
	runner := getSharedRunner()

	msg := createTestMessage()

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}

	// Check that metadata was added by WASM
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(msgErrGettingMetadata, err)
	}

	if meta["wasm-processed"] != "true" {
		t.Error("expected wasm-processed metadata to be 'true'")
	}

	// Check that data was modified
	data, err := msg.GetData()
	if err != nil {
		t.Fatalf("error getting data: %v", err)
	}

	if len(data) == 0 {
		t.Error("expected non-empty data")
	}
}

func TestProcessWithEnvironment(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Env: map[string]string{
			"TEST_ENV": "test-value",
		},
		Format: "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Errorf(msgErrClosingRunner, err)
		}
	}()

	msg := createTestMessage()

	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}

	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(msgErrGettingMetadata, err)
	}

	if meta["test-env-value"] != "test-value" {
		t.Errorf("expected test-env-value to be 'test-value', got %s", meta["test-env-value"])
	}
}

func TestProcessWithArgs(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Args:    []string{"arg1", "arg2", "arg3"},
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Errorf(msgErrClosingRunner, err)
		}
	}()

	msg := createTestMessage()

	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}

	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf("error getting metadata: %v", err)
	}

	if meta["args"] == "" {
		t.Error("expected args metadata to be set")
	}
}

func TestProcessTimeout(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath("infiniteloop.wasm"),
		Timeout: time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Errorf(msgErrClosingRunner, err)
		}
	}()

	start := time.Now()
	err = processBounded(t, runner, createDataMessage("loop"), 10*time.Second)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal(errMsgExpectedError)
	}
	if elapsed > 3*time.Second {
		t.Errorf("timeout took too long: %v", elapsed)
	}

	// A stopped module must not freeze the process at the next garbage collection, and the runner
	// must still process the next event.
	runtime.GC()
	msg := createDataMessage("ok")
	if err := processBounded(t, runner, msg, 10*time.Second); err != nil {
		t.Fatalf("event after the timeout: %v", err)
	}
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(msgErrGettingMetadata, err)
	}
	if meta["handled"] != "true" {
		t.Errorf("expected handled metadata after the timeout, got %v", meta)
	}
}

// createDataMessage creates a test message with the given data.
func createDataMessage(data string) *message.RunnerMessage {
	stub := testutil.NewAdapter([]byte(data), map[string]string{"source": "test"})
	stub.ID = []byte(testMsgID)
	return message.NewRunnerMessage(stub)
}

// processBounded runs Process and fails the test when it does not return within limit, so a
// module that is not stopped fails the test instead of hanging it.
func processBounded(t *testing.T, runner connectors.Runner, msg *message.RunnerMessage, limit time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- runner.Process(context.Background(), message.NewRunnerInput(msg))
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		t.Fatalf("Process did not return within %v", limit)
		return nil
	}
}

func TestProcessWasmError(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath("errorrunner.wasm"),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Errorf(msgErrClosingRunner, err)
		}
	}()

	msg := createTestMessage()

	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil {
		t.Fatal(errMsgExpectedError)
	}
}

func TestCloseSuccess(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}

	err = runner.Close()
	if err != nil {
		t.Fatalf("error closing runner: %v", err)
	}

	// Second close should not error
	err = runner.Close()
	if err != nil {
		t.Fatalf("error on second close: %v", err)
	}
}

func TestCloseMultipleCalls(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}

	// Multiple closes should be safe
	for i := 0; i < 3; i++ {
		if err := runner.Close(); err != nil {
			t.Errorf("error on close #%d: %v", i+1, err)
		}
	}
}

func TestProcessMultipleMessages(t *testing.T) {
	t.Parallel()
	runner := getSharedRunner()

	// Process multiple messages
	for i := 0; i < 5; i++ {
		stub := testutil.NewAdapter([]byte("test data"), map[string]string{
			"iteration": string(rune(i)),
		})
		stub.ID = []byte(testMsgID)
		msg := message.NewRunnerMessage(stub)

		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		if err != nil {
			t.Fatalf("error processing message %d: %v", i, err)
		}

		// Verify processing occurred
		resultMeta, err := msg.GetMetadata()
		if err != nil {
			t.Fatalf("error getting metadata for message %d: %v", i, err)
		}

		if resultMeta["wasm-processed"] != "true" {
			t.Errorf("message %d was not processed correctly", i)
		}
	}
}

func TestProcessEmptyMetadata(t *testing.T) {
	t.Parallel()
	runner := getSharedRunner()

	stub := testutil.NewAdapter([]byte(testMsgData), map[string]string{})
	stub.ID = []byte(testMsgID)
	msg := message.NewRunnerMessage(stub)

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}

	if msg == nil {
		t.Fatal(msgProcessReturnedNil)
	}
}

func TestProcessEmptyData(t *testing.T) {
	t.Parallel()
	runner := getSharedRunner()

	stub := testutil.NewAdapter([]byte{}, map[string]string{
		"test": "value",
	})
	stub.ID = []byte(testMsgID)
	msg := message.NewRunnerMessage(stub)

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
}

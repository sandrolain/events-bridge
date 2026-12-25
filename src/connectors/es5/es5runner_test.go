package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

const (
	scriptFileName        = "script.js"
	errMsgWriteScript     = "failed to write script file: %v"
	errMsgCreateRunner    = "failed to create runner: %v"
	errMsgProcessReturned = "process returned error: %v"
	benchID               = "bench-id"
	benchData             = "benchmark test data"
	benchDataComplex      = "benchmark test data for complex processing"
	benchSource           = "bench"
)

func TestNewRunner_InvalidConfigType(t *testing.T) {
	t.Parallel()

	_, err := NewRunner(struct{}{})
	if err == nil {
		t.Fatalf("expected error for invalid config type, got nil")
	}

	if !strings.Contains(err.Error(), "invalid config type") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewRunner_ReadFileError(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:             filepath.Join(t.TempDir(), "missing.js"),
		Timeout:          time.Second,
		MaxCallStackSize: 1000000,
	}
	_, err := NewRunner(cfg)
	if err == nil {
		t.Fatalf("expected error when reading missing file, got nil")
	}

	if !strings.Contains(err.Error(), "failed to read js file") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestES5RunnerProcessSuccess(t *testing.T) {
	t.Skip("FIXME: goja error handling issue - returns pointer instead of error message")
	t.Parallel()

	dir := t.TempDir()
	scriptPath := filepath.Join(dir, scriptFileName)
	script := `// Access message object and set metadata
if (typeof message !== 'undefined') {
	message.AddMetadata("processed", "true");
	message.AddMetadata("status", "ok");
}`
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf(errMsgWriteScript, err)
	}

	cfg := &RunnerConfig{
		Path:             scriptPath,
		Timeout:          time.Second,
		MaxCallStackSize: 1000000,
	}

	runnerAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgCreateRunner, err)
	}
	runner, ok := runnerAny.(*ES5Runner)
	if !ok {
		t.Fatal("failed to cast to ES5Runner")
	}

	stub := testutil.NewAdapter([]byte("hello"), map[string]string{"source": "test"})
	stub.ID = []byte("id")
	msg := message.NewRunnerMessage(stub)

	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf("process returned error: %v", err)
	}

	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf("failed to get metadata: %v", err)
	}
	if meta["processed"] != "true" {
		t.Fatalf("expected processed metadata to be true, got %q", meta["processed"])
	}
	if meta["status"] != "ok" {
		t.Fatalf("expected status metadata to be ok, got %q", meta["status"])
	}
}

func TestES5RunnerCanRebuildAfterClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), scriptFileName)
	require.NoError(t, os.WriteFile(path, []byte("var value = 42;"), 0600))
	baseline := runtime.NumGoroutine()
	cfg := &RunnerConfig{Path: path, Timeout: time.Second, MaxCallStackSize: 1000000}
	for i := 0; i < 3; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("hello"), nil))
		require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
		require.NoError(t, runner.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

type testKeyValueReader struct {
	value  []byte
	found  bool
	called bool
}

func (r *testKeyValueReader) Get(ctx context.Context, key string) ([]byte, bool, error) {
	r.called = true
	if key != "customer:42" || ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	return r.value, r.found, nil
}

func TestES5RunnerReadsGrantedService(t *testing.T) {
	scriptPath := filepath.Join(t.TempDir(), scriptFileName)
	script := `services.customerCache.get("customer:42");`
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	runnerAny, err := NewRunner(&RunnerConfig{Path: scriptPath, Timeout: time.Second, MaxCallStackSize: 1000000})
	if err != nil {
		t.Fatal(err)
	}
	reader := &testKeyValueReader{value: []byte("Ada"), found: true}
	runner := runnerAny.(*ES5Runner)
	if err := runner.ConfigureServices(map[string]connectors.ServiceBinding{
		"customerCache": {Operations: map[string]bool{"get": true}, KeyValue: reader},
	}); err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("{}"), nil))
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf("process failed (reader called=%t): %v", reader.called, err)
	}
	if !reader.called {
		t.Fatal("service lookup was not called")
	}
}

type testServiceWriter struct {
	key     string
	value   []byte
	ttl     time.Duration
	deleted string
	err     error
}

func (w *testServiceWriter) Set(_ context.Context, key string, value []byte, ttl time.Duration) error {
	w.key, w.value, w.ttl = key, value, ttl
	return w.err
}

func (w *testServiceWriter) Delete(_ context.Context, key string) error {
	w.deleted = key
	return w.err
}

type testQueryExecutor struct {
	rows   []map[string]any
	err    error
	name   string
	params map[string]any
}

type testCommandExecutor struct {
	result map[string]any
	err    error
	name   string
	params map[string]any
}

func (e *testCommandExecutor) Exec(_ context.Context, name string, params map[string]any) (map[string]any, error) {
	e.name, e.params = name, params
	return e.result, e.err
}

func (q *testQueryExecutor) Query(_ context.Context, name string, params map[string]any) ([]map[string]any, error) {
	q.name, q.params = name, params
	return q.rows, q.err
}

func newES5ServiceRunner(t *testing.T, script string, binding connectors.ServiceBinding) (*ES5Runner, *message.RunnerMessage) {
	t.Helper()
	path := filepath.Join(t.TempDir(), scriptFileName)
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	instance, err := NewRunner(&RunnerConfig{Path: path, Timeout: time.Second, MaxCallStackSize: 1000000})
	if err != nil {
		t.Fatal(err)
	}
	runner := instance.(*ES5Runner)
	if err := runner.ConfigureServices(map[string]connectors.ServiceBinding{"x": binding}); err != nil {
		t.Fatal(err)
	}
	return runner, message.NewRunnerMessage(testutil.NewAdapter([]byte("{}"), nil))
}

func TestES5RunnerSetsGrantedServiceWithAndWithoutTTL(t *testing.T) {
	for _, tc := range []struct {
		script  string
		wantTTL time.Duration
	}{
		{script: `services.x.set("k", "v");`},
		{script: `services.x.set("k", "v", 3);`, wantTTL: 3 * time.Second},
	} {
		writer := &testServiceWriter{}
		runner, msg := newES5ServiceRunner(t, tc.script, connectors.ServiceBinding{Operations: map[string]bool{"set": true}, KeyValueWriter: writer})
		if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
			t.Fatal(err)
		}
		if writer.key != "k" || string(writer.value) != "v" || writer.ttl != tc.wantTTL {
			t.Fatalf("Set got (%q, %q, %v)", writer.key, writer.value, writer.ttl)
		}
	}
}

func TestES5RunnerDeletesGrantedService(t *testing.T) {
	writer := &testServiceWriter{}
	runner, msg := newES5ServiceRunner(t, `services.x.delete("k");`, connectors.ServiceBinding{Operations: map[string]bool{"delete": true}, KeyValueWriter: writer})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	if writer.deleted != "k" {
		t.Fatalf("Delete key = %q", writer.deleted)
	}
}

func TestES5RunnerQueriesGrantedService(t *testing.T) {
	query := &testQueryExecutor{rows: []map[string]any{{"name": "Ada"}}}
	runner, msg := newES5ServiceRunner(t, `var rows = services.x.query("people", {active: true}); message.AddMetadata("name", rows[0].name);`, connectors.ServiceBinding{Operations: map[string]bool{"query": true}, Query: query})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if meta["name"] != "Ada" || query.name != "people" || query.params["active"] != true {
		t.Fatalf("query result/args not propagated: meta=%v query=%+v", meta, query)
	}
}

func TestES5RunnerExecutesGrantedServiceCommand(t *testing.T) {
	executor := &testCommandExecutor{result: map[string]any{"insertedId": "abc"}}
	runner, msg := newES5ServiceRunner(t, `var result = services.x.exec("insert", {name: "Ada"}); message.AddMetadata("id", result.insertedId);`, connectors.ServiceBinding{Operations: map[string]bool{"exec": true}, Exec: executor})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if meta["id"] != "abc" || executor.name != "insert" || executor.params["name"] != "Ada" {
		t.Fatalf("exec result/args not propagated: meta=%v exec=%+v", meta, executor)
	}
}

func TestES5RunnerOmitsUngrantExec(t *testing.T) {
	executor := &testCommandExecutor{}
	runner, msg := newES5ServiceRunner(t, `message.AddMetadata("method", typeof services.x.exec);`, connectors.ServiceBinding{Exec: executor})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if meta["method"] != "undefined" {
		t.Fatalf("ungranted exec type = %v", meta["method"])
	}
}

func TestES5RunnerExecProviderErrorSurfaces(t *testing.T) {
	wantErr := errors.New("provider failed")
	executor := &testCommandExecutor{err: wantErr}
	runner, msg := newES5ServiceRunner(t, `services.x.exec("write");`, connectors.ServiceBinding{Operations: map[string]bool{"exec": true}, Exec: executor})
	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
		t.Fatalf("Process error = %v, want %q", err, wantErr)
	}
}

func TestES5RunnerExecRejectsNonObjectParams(t *testing.T) {
	runner, msg := newES5ServiceRunner(t, `services.x.exec("write", "invalid");`, connectors.ServiceBinding{Operations: map[string]bool{"exec": true}, Exec: &testCommandExecutor{}})
	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !strings.Contains(err.Error(), "exec params must be an object") {
		t.Fatalf("Process error = %v, want invalid params error", err)
	}
}

func TestES5RunnerOmitsUngrantServices(t *testing.T) {
	writer := &testServiceWriter{}
	runner, msg := newES5ServiceRunner(t, `message.AddMetadata("method", typeof services.x.set);`, connectors.ServiceBinding{KeyValueWriter: writer})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if meta["method"] != "undefined" {
		t.Fatalf("set typeof = %q", meta["method"])
	}
}

func TestES5RunnerServiceProviderErrorSurfaces(t *testing.T) {
	writer := &testServiceWriter{err: errors.New("write failed")}
	runner, msg := newES5ServiceRunner(t, `services.x.set("k", "v");`, connectors.ServiceBinding{Operations: map[string]bool{"set": true}, KeyValueWriter: writer})
	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !strings.Contains(err.Error(), "js execution error") {
		t.Fatalf("expected script error, got %v", err)
	}
}

func TestES5RunnerInvalidServiceTTLThrows(t *testing.T) {
	for _, ttl := range []string{"-1", `"invalid"`, "NaN", "Infinity"} {
		writer := &testServiceWriter{}
		runner, msg := newES5ServiceRunner(t, `services.x.set("k", "v", `+ttl+`);`, connectors.ServiceBinding{Operations: map[string]bool{"set": true}, KeyValueWriter: writer})
		if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil || !strings.Contains(err.Error(), "ttlSeconds must be a non-negative number") {
			t.Fatalf("expected invalid TTL %s to throw the TTL validation error, got %v", ttl, err)
		}
	}
}

func TestES5RunnerOutOfRangeServiceTTLThrows(t *testing.T) {
	for _, ttl := range []string{"1e10", "1e-12"} {
		writer := &testServiceWriter{}
		runner, msg := newES5ServiceRunner(t, `services.x.set("k", "v", `+ttl+`);`, connectors.ServiceBinding{Operations: map[string]bool{"set": true}, KeyValueWriter: writer})
		if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil || !strings.Contains(err.Error(), "ttlSeconds is out of range") {
			t.Fatalf("expected out-of-range TTL %s error, got %v", ttl, err)
		}
	}
}

func TestES5RunnerProcessRuntimeError(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	scriptPath := filepath.Join(dir, scriptFileName)
	script := `throw new Error("boom");`
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf(errMsgWriteScript, err)
	}

	cfg := &RunnerConfig{
		Path:             scriptPath,
		Timeout:          time.Second,
		MaxCallStackSize: 1000000,
	}
	runnerAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgCreateRunner, err)
	}
	runner, ok := runnerAny.(*ES5Runner)
	if !ok {
		t.Fatal("failed to cast runner to ES5Runner")
	}

	stub := testutil.NewAdapter([]byte("payload"), nil)
	msg := message.NewRunnerMessage(stub)
	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil {
		t.Fatalf("expected runtime error, got nil")
	}

	if !strings.Contains(err.Error(), "js execution error") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestES5RunnerProcessInvalidServiceMethod(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	scriptPath := filepath.Join(dir, scriptFileName)
	script := `message.invalidMethod("test");`
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf(errMsgWriteScript, err)
	}

	cfg := &RunnerConfig{
		Path:             scriptPath,
		Timeout:          time.Second,
		MaxCallStackSize: 1000000,
	}

	runnerAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errMsgCreateRunner, err)
	}
	runner, ok := runnerAny.(*ES5Runner)
	if !ok {
		t.Fatal("failed to cast runner to ES5Runner")
	}

	stub := testutil.NewAdapter([]byte("payload"), nil)
	msg := message.NewRunnerMessage(stub)
	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil {
		t.Fatalf("expected error, got nil")
	}

	if !strings.Contains(err.Error(), "js execution error") {
		t.Fatalf("unexpected error: %v", err)
	}
}

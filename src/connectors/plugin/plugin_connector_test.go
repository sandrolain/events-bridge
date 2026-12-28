package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/sandrolain/events-bridge/src/connectors/plugin/manager"
	"github.com/sandrolain/events-bridge/src/message"
)

// locateTestPlugin returns the path to the pre-built test plugin binary.
// It expects the asset to be built beforehand via: task build-test-plugin-connector
// or by setting TEST_PLUGIN_CONNECTOR_BIN environment variable.
func locateTestPlugin(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("TEST_PLUGIN_CONNECTOR_BIN"); p != "" {
		if _, err := os.Stat(p); err == nil { //nolint:gosec // path comes from a trusted env variable set by CI/developer
			return p
		}
	}
	name := "test-plugin-connector"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	// From package path src/connectors/plugin reach repo root ../../..
	candidates := []string{
		filepath.Clean(filepath.Join("..", "..", "..", "bin", name)),
		filepath.Clean(filepath.Join("..", "..", "bin", name)), // fallback
		filepath.Clean(filepath.Join("testassets", name)),      // local task output
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c
		}
	}
	t.Skipf("test plugin binary not found (looked in %v) - run 'task build-test-plugin-connector' first", candidates)
	return "" // unreachable
}

func newPluginConfig(execPath string, name string) manager.PluginConfig {
	return manager.PluginConfig{
		Name:           name,
		Exec:           execPath,
		Protocol:       "unix",
		Output:         true,
		Retry:          10,
		Delay:          100 * time.Millisecond,
		StatusInterval: 500 * time.Millisecond,
		Timeout:        2 * time.Second,
	}
}

func TestPluginSource(t *testing.T) {
	execPath := locateTestPlugin(t)
	name := "tp-src-" + sanitizeName(t.Name())
	cfg := &SourceConfig{Plugin: newPluginConfig(execPath, name)}
	srcAny, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("NewSource error: %v", err)
	}
	src, ok := srcAny.(*PluginSource)
	if !ok {
		t.Fatal("failed to cast source to PluginSource")
	}

	ch, err := src.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("Produce error: %v", err)
	}

	received := 0
	timeout := time.After(2 * time.Second)
	for received < 3 { // expected messages from test plugin
		select {
		case <-timeout:
			t.Fatalf("timeout waiting for messages, got %d", received)
		case m := <-ch:
			if m == nil {
				continue
			}
			switch received {
			case 0:
				if err := m.AckSource(false); err != nil {
					t.Fatalf("ACK without reply data failed: %v", err)
				}
				if err := m.AckSource(false); err != nil {
					t.Fatalf("repeated ACK failed: %v", err)
				}
				if err := m.Nak(); err == nil {
					t.Fatal("conflicting NAK after ACK succeeded")
				}
			case 1:
				m.SetData([]byte("processed"))
				m.AddMetadata("processed", "true")
				if err := m.AckSource(true); err != nil {
					t.Fatalf("ACK with reply data failed: %v", err)
				}
			case 2:
				if err := m.Nak(); err != nil {
					t.Fatalf("NAK failed: %v", err)
				}
			}
			received++
		}
	}
	if err := src.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

func TestPluginSourceStreamEnd(t *testing.T) {
	execPath := locateTestPlugin(t)
	for _, test := range []struct {
		end       string
		wantFault bool
	}{
		{end: "normal"},
		{end: "error", wantFault: true},
		{end: "crash", wantFault: true},
	} {
		t.Run(test.end, func(t *testing.T) {
			cfg := &SourceConfig{
				Plugin: newPluginConfig(execPath, "tp-end-"+test.end),
				Config: map[string]string{"end": test.end},
			}
			// The second generation is what the supervisor builds after a fault: it needs a live process.
			for generation := 1; generation <= 2; generation++ {
				checkSourceStreamEnd(t, cfg, test.wantFault)
			}
		})
	}
}

func checkSourceStreamEnd(t *testing.T, cfg *SourceConfig, wantFault bool) {
	t.Helper()
	srcAny, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("NewSource error: %v", err)
	}
	src := srcAny.(*PluginSource)
	defer func() {
		if err := src.Close(); err != nil {
			t.Errorf("Close error: %v", err)
		}
	}()
	faults := make(chan error, 10)
	src.SetFaultHandler(func(err error) { faults <- err })

	events, err := src.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("Produce error: %v", err)
	}
	received := 0
	timeout := time.After(5 * time.Second)
	for open := true; open; {
		select {
		case _, open = <-events:
			if open {
				received++
			}
		case <-timeout:
			t.Fatalf("event channel still open after the stream ended (%d events)", received)
		}
	}
	if received != 3 {
		t.Errorf("received %d events, want 3", received)
	}
	want := 0
	if wantFault {
		want = 1
	}
	if got := len(faults); got != want {
		t.Errorf("reported %d faults, want %d", got, want)
	}
}

func TestPluginRunner(t *testing.T) {
	execPath := locateTestPlugin(t)
	name := "tp-run-" + sanitizeName(t.Name())
	cfg := &RunnerConfig{Plugin: newPluginConfig(execPath, name), Timeout: 2 * time.Second}
	rAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	r, ok := rAny.(*PluginRunner)
	if !ok {
		t.Fatal("failed to cast runner to PluginRunner")
	}

	// JSON payload the runner will convert to CBOR
	payload := map[string]any{"hello": "world", "num": 42}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal payload: %v", err)
	}
	// Compose a RunnerMessage from a stub source message
	sm := &stubSourceMessage{meta: map[string]string{"content-type": "application/json"}, data: data, id: []byte("id1")}
	msg := message.NewRunnerMessage(sm)

	err = r.Process(context.Background(), message.NewRunnerInput(msg))
	if err != nil {
		t.Fatalf("Process error: %v", err)
	}
	md, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf("failed to get metadata: %v", err)
	}
	if md == nil || md["processed"] != "true" {
		t.Fatalf("expected processed metadata, got %#v", md)
	}

	// Decode CBOR back to map
	var decoded map[string]any
	outData, err := msg.GetData()
	if err != nil {
		t.Fatalf("GetData error: %v", err)
	}
	if err := cbor.Unmarshal(outData, &decoded); err != nil {
		t.Fatalf("failed to unmarshal CBOR: %v", err)
	}
	if decoded["hello"] != "world" {
		t.Fatalf("unexpected decoded data: %#v", decoded)
	}
	// number may decode as uint64 or float64 depending on cbor settings
	switch v := decoded["num"].(type) {
	case uint64:
		if v != 42 {
			t.Fatalf("unexpected num: %v", v)
		}
	case float64:
		if int(v) != 42 {
			t.Fatalf("unexpected num: %v", v)
		}
	default:
		t.Fatalf("unexpected num type: %T", v)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Runner Close error: %v", err)
	}
}

func TestPluginRunnerConsume(t *testing.T) {
	// Test runner in consume-like mode (similar to old target behavior)
	execPath := locateTestPlugin(t)
	name := "tp-run-consume-" + sanitizeName(t.Name())
	cfg := &RunnerConfig{Plugin: newPluginConfig(execPath, name), Timeout: 2 * time.Second}
	rAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf("NewRunner error: %v", err)
	}
	r, ok := rAny.(*PluginRunner)
	if !ok {
		t.Fatal("failed to cast runner to PluginRunner")
	}

	// Use JSON data like the main runner test (runner always processes through Runner interface)
	payload := map[string]any{"test": "consume"}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal payload: %v", err)
	}
	sm := &stubSourceMessage{meta: map[string]string{"k": "v"}, data: data, id: []byte("id2")}
	msg := message.NewRunnerMessage(sm)
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf("Process error: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Runner Close error: %v", err)
	}
}

// stubSourceMessage implements message.SourceMessage for tests
type stubSourceMessage struct {
	id   []byte
	meta map[string]string
	data []byte
}

func (s *stubSourceMessage) GetID() []byte                           { return s.id }
func (s *stubSourceMessage) GetMetadata() (map[string]string, error) { return s.meta, nil }
func (s *stubSourceMessage) GetData() ([]byte, error)                { return s.data, nil }
func (s *stubSourceMessage) Ack(data *message.Reply) error           { return nil }
func (s *stubSourceMessage) Nak() error                              { return errors.New("nak not implemented in stub") }

// sanitizeName replaces problematic characters in test names
func sanitizeName(s string) string {
	b := make([]rune, 0, len(s))
	for _, r := range s {
		switch r {
		case '/', ' ', ':':
			b = append(b, '-')
		default:
			b = append(b, r)
		}
	}
	return string(b)
}

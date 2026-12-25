package main

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestJSONSchemaRunnerCanRebuildAfterClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	cfg := &RunnerConfig{Schema: `{"type":"object"}`}
	for i := 0; i < 3; i++ {
		instance, input, _ := runner(t, cfg)
		require.NoError(t, instance.Process(context.Background(), input))
		require.NoError(t, instance.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

type testSource struct {
	data []byte
	meta map[string]string
}

func (s *testSource) GetID() []byte                           { return nil }
func (s *testSource) GetData() ([]byte, error)                { return s.data, nil }
func (s *testSource) GetMetadata() (map[string]string, error) { return s.meta, nil }
func (s *testSource) Ack(*message.Reply) error                { return nil }
func (s *testSource) Nak() error                              { return nil }

func runner(t *testing.T, cfg *RunnerConfig) (*JSONSchemaRunner, *message.RunnerInput, *testSource) {
	t.Helper()
	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := &testSource{data: []byte(`{"secretProp":"secretValue"}`), meta: map[string]string{"schema.valid": "source", "schema.error": "source"}}
	return r.(*JSONSchemaRunner), message.NewRunnerInput(message.NewRunnerMessage(s)), s
}
func TestRunnerMarkRedactsAndPreservesPayload(t *testing.T) {
	r, m, _ := runner(t, &RunnerConfig{Schema: `{"type":"object","required":["absentSecret"]}`, OnInvalid: "mark", InvalidStatus: 422})
	if err := r.Process(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	meta, data, err := m.GetMetadataAndData()
	if err != nil {
		t.Fatal(err)
	}
	if meta["schema.valid"] != "false" || meta["reply.status"] != "422" {
		t.Fatalf("metadata: %#v", meta)
	}
	if strings.Contains(meta["schema.error"], "secret") || strings.Contains(meta["schema.error"], "absentSecret") {
		t.Fatalf("leaked value/name: %q", meta["schema.error"])
	}
	if string(data) != `{"secretProp":"secretValue"}` {
		t.Fatalf("payload changed: %q", data)
	}
}
func TestRunnerInvalidJSONAndTrailing(t *testing.T) {
	r, m, s := runner(t, &RunnerConfig{Schema: `{"required":["x"]}`, OnInvalid: "mark"})
	for _, data := range []string{"", `not json`, `{} {`} {
		s.data = []byte(data)
		if err := r.Process(context.Background(), m); err != nil {
			t.Fatal(err)
		}
		meta, _, _ := m.GetMetadataAndData()
		if meta["schema.error"] != "invalid JSON" {
			t.Fatalf("%q: %#v", data, meta)
		}
	}
}
func TestValidationFormatAndLargeNumbers(t *testing.T) {
	if got := safeValidationError(fmt.Errorf("validating $: validating $.properties.x: maximum: secret payload")); got != "validating $: validating $.properties.x: maximum" {
		t.Fatal(got)
	}
	for _, tc := range []struct {
		schema, payload string
		valid           bool
	}{{`{"const":9007199254740992}`, `9007199254740992`, true}, {`{"const":9007199254740992}`, `9007199254740993`, false}} {
		r, err := NewRunner(&RunnerConfig{Schema: tc.schema})
		if err != nil {
			t.Fatal(err)
		}
		s := &testSource{data: []byte(tc.payload)}
		m := message.NewRunnerInput(message.NewRunnerMessage(s))
		err = r.Process(context.Background(), m)
		if (err == nil) != tc.valid {
			t.Fatalf("schema %s payload %s: %v", tc.schema, tc.payload, err)
		}
	}
}

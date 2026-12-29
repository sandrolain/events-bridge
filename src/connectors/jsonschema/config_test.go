package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sandrolain/events-bridge/src/message"
)

func newInput(payload string) *message.RunnerInput {
	return message.NewRunnerInput(message.NewRunnerMessage(&testSource{data: []byte(payload), meta: map[string]string{}}))
}

func TestNewRunnerRejectsBadConfiguration(t *testing.T) {
	for name, cfg := range map[string]*RunnerConfig{
		"no schema":           {},
		"schema and path":     {Schema: `{}`, Path: "schema.json"},
		"missing file":        {Path: filepath.Join(t.TempDir(), "missing.json")},
		"bad JSON":            {Schema: `{`},
		"bad pattern":         {Schema: `{"pattern":"("}`},
		"remote ref":          {Schema: `{"$ref":"https://example.com/schema.json"}`},
		"draft-04":            {Schema: `{"$schema":"http://json-schema.org/draft-04/schema#"}`},
		"2019-09":             {Schema: `{"$schema":"https://json-schema.org/draft/2019-09/schema"}`},
		"draft-07 no hash":    {Schema: `{"$schema":"http://json-schema.org/draft-07/schema"}`},
		"unknown onInvalid":   {Schema: `{}`, OnInvalid: "drop"},
		"status with fail":    {Schema: `{}`, InvalidStatus: 400},
		"status out of range": {Schema: `{}`, OnInvalid: "mark", InvalidStatus: 200},
		"schema too large":    {Schema: `{"type":"object"}`, MaxSchemaBytes: 5},
		"negative size":       {Schema: `{}`, MaxSchemaBytes: -1},
		"negative input size": {Schema: `{}`, MaxInputBytes: -1},
		"schema not a file":   {Path: t.TempDir()},
	} {
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	if _, err := NewRunner("wrong"); err == nil {
		t.Error("expected an error for a wrong config type")
	}
	if _, ok := NewRunnerConfig().(*RunnerConfig); !ok {
		t.Error("unexpected config type")
	}
}

// Every supported version must also validate, not only start.
func TestSupportedSchemaVersionsValidate(t *testing.T) {
	for _, version := range []string{
		"http://json-schema.org/draft-07/schema#",
		"https://json-schema.org/draft-07/schema#",
		"https://json-schema.org/draft/2020-12/schema",
	} {
		path := filepath.Join(t.TempDir(), "schema.json")
		if err := os.WriteFile(path, []byte(`{"$schema":"`+version+`","type":"object"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		r, err := NewRunner(&RunnerConfig{Path: path})
		if err != nil {
			t.Fatalf("%s: %v", version, err)
		}
		if err := r.Process(context.Background(), newInput(`{}`)); err != nil {
			t.Errorf("%s: %v", version, err)
		}
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}
}

// The expected texts come from real library errors, so a change of its message format fails here.
func TestFailModeErrorsCarryNoPayloadData(t *testing.T) {
	for _, tc := range []struct{ schema, payload, want string }{
		{`{"type":"string"}`, `12345`, "validating root: type"},
		{`{"properties":{"a":{"maximum":1}}}`, `{"a":987654}`, "validating root: validating /properties/a: maximum"},
		{`{"additionalProperties":false}`, `{"SECRETNAME":1}`, "validating root: additionalProperties"},
		{`{"anyOf":[{"type":"string"}]}`, `{"SECRETNAME":"SECRETVALUE"}`, "validating root: anyOf"},
		{`{"oneOf":[{"type":"string"}]}`, `{"SECRETNAME":"SECRETVALUE"}`, "validating root: oneOf"},
		{`{"enum":["x"]}`, `"SECRET: validating SECRETVALUE"`, "validating root: enum"},
		{`{"const":"x"}`, `"SECRETVALUE\nvalidating SECRETNAME: type"`, "validating root: const"},
	} {
		r, err := NewRunner(&RunnerConfig{Schema: tc.schema})
		if err != nil {
			t.Fatal(err)
		}
		err = r.Process(context.Background(), newInput(tc.payload))
		if err == nil || !message.IsPermanent(err) {
			t.Fatalf("%s: expected a permanent error, got %v", tc.schema, err)
		}
		for _, leak := range []string{"SECRET", "12345", "987654"} {
			if strings.Contains(err.Error(), leak) {
				t.Errorf("%s: error leaks payload data: %q", tc.schema, err)
			}
		}
		if err.Error() != tc.want {
			t.Errorf("%s: error = %q, want %q", tc.schema, err, tc.want)
		}
	}
}

func TestSafeValidationErrorUnknownFormat(t *testing.T) {
	for _, text := range []string{"boom", "other: SECRET", "validating : type", "validating root: two words"} {
		if got := safeValidationError(errors.New(text)); got != genericError {
			t.Errorf("%q: got %q", text, got)
		}
	}
	long := "validating " + strings.Repeat("é", maxErrorBytes) + ": type"
	if got := safeValidationError(errors.New(long)); len(got) > maxErrorBytes {
		t.Errorf("length = %d", len(got))
	}
}

func TestMarkValidOverwritesSourceMetadata(t *testing.T) {
	r, m, s := runner(t, &RunnerConfig{Schema: `{"type":"object"}`, OnInvalid: "mark", InvalidStatus: 422})
	s.data = []byte(`{}`)
	if err := r.Process(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	meta, err := m.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if meta["schema.valid"] != "true" || meta["schema.error"] != "" || meta["reply.status"] != "" {
		t.Fatalf("metadata: %#v", meta)
	}
}

func TestProcessCancelledContext(t *testing.T) {
	r, err := NewRunner(&RunnerConfig{Schema: `{}`})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Process(ctx, newInput(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestProcessConcurrently(t *testing.T) {
	r, err := NewRunner(&RunnerConfig{Schema: `{"$defs":{"n":{"type":"integer"}},"properties":{"a":{"$ref":"#/$defs/n"}}}`})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Process(context.Background(), newInput(`{"a":1}`)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}

func TestPayloadsThatWouldEscapeValidationAreRejected(t *testing.T) {
	for _, tc := range []struct{ schema, payload, want string }{
		{`{"maximum":100}`, `1e1000001`, "number out of range"},
		{`{"minimum":0}`, `-1E-1000001`, "number out of range"},
		{`{}`, strings.Repeat("9", maxNumberLength+1), "number out of range"},
		{`{}`, `{"q":0,"q":1}`, "duplicate object key"},
		{`{}`, `[{"a":{"q":0,"q":1}}]`, "duplicate object key"},
		{`{}`, strings.Repeat("[", maxDepth+1) + strings.Repeat("]", maxDepth+1), "payload nesting too deep"},
		{`{"type":"string"}`, "\"\xff\"", "invalid JSON"},
		{`{}`, `[1,]`, "invalid JSON"},
		{`{}`, `{"a":1`, "invalid JSON"},
		{`{}`, `]`, "invalid JSON"},
		{`{}`, `"` + strings.Repeat("a", 100) + `"`, payloadTooLarge},
		{`{"dependentRequired":{"SECRET":["b"]}}`, `{"SECRET":1}`, "validating root: dependentRequired"},
	} {
		limit := 0 // the default
		if tc.want == payloadTooLarge {
			limit = 64
		}
		r, err := NewRunner(&RunnerConfig{Schema: tc.schema, MaxInputBytes: limit})
		if err != nil {
			t.Fatal(err)
		}
		err = r.Process(context.Background(), newInput(tc.payload))
		if err == nil || err.Error() != tc.want || !message.IsPermanent(err) {
			t.Errorf("%.40s: error = %v, want %q", tc.payload, err, tc.want)
		}
	}
}

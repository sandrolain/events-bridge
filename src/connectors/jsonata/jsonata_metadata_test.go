package main

import (
	"context"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

func metadataRunner(t *testing.T, expressions map[string]string, optional []string) (connectorsRunner interface {
	Process(context.Context, *message.RunnerInput) error
	Close() error
}) {
	t.Helper()
	r, err := NewRunner(&RunnerConfig{Metadata: expressions, OptionalMetadata: optional, ExposeMetadata: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestMetadataExtractionScalarsAndPayload(t *testing.T) {
	data := []byte(`{"n":7,"s":"text","b":true}`)
	r := metadataRunner(t, map[string]string{"n": "$.n", "s": "$.s", "b": "$.b"}, nil)
	defer r.Close()
	msg := newRunnerMsg(data, map[string]string{"old": "kept"}, "id")
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	got, _ := msg.GetData()
	if string(got) != string(data) {
		t.Fatalf("payload changed: %s", got)
	}
	meta, _ := msg.GetMetadata()
	for k, want := range map[string]string{"n": "7", "s": "text", "b": "true", "old": "kept"} {
		if meta[k] != want {
			t.Errorf("%s=%q want %q", k, meta[k], want)
		}
	}
}

func TestMetadataFailuresDoNotWriteAndArePermanent(t *testing.T) {
	for _, expr := range []string{"null", "{}", "[]"} {
		t.Run(expr, func(t *testing.T) {
			r := metadataRunner(t, map[string]string{"new": expr}, nil)
			defer r.Close()
			msg := newRunnerMsg([]byte(`{}`), map[string]string{"old": "v"}, "id")
			err := r.Process(context.Background(), message.NewRunnerInput(msg))
			if err == nil || !message.IsPermanent(err) {
				t.Fatalf("err=%v", err)
			}
			meta, _ := msg.GetAllMetadata()
			if meta["new"] != "" {
				t.Fatalf("metadata written: %v", meta)
			}
		})
	}
	r, err := NewRunner(&RunnerConfig{Metadata: map[string]string{"new": `"12345"`}, MaxMetadataValueBytes: 4, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	msg := newRunnerMsg([]byte(`{}`), map[string]string{"old": "v"}, "id")
	err = r.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !message.IsPermanent(err) {
		t.Fatalf("oversized err=%v", err)
	}
	meta, _ := msg.GetAllMetadata()
	if meta["new"] != "" {
		t.Fatalf("metadata written: %v", meta)
	}
	r.Close()
}

func TestMetadataUndefinedRequiredAndOptionalRemoval(t *testing.T) {
	for _, optional := range [][]string{nil, {"x"}} {
		r := metadataRunner(t, map[string]string{"x": "$.missing"}, optional)
		msg := newRunnerMsg([]byte(`{}`), map[string]string{"x": "spoof"}, "id")
		err := r.Process(context.Background(), message.NewRunnerInput(msg))
		if len(optional) == 0 {
			if err == nil || !message.IsPermanent(err) {
				t.Fatalf("required undefined err=%v", err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			meta, _ := msg.GetAllMetadata()
			if meta["x"] != "" {
				t.Fatalf("key survived: %v", meta)
			}
		}
		r.Close()
	}
	r := metadataRunner(t, map[string]string{"x": "$.missing"}, []string{"x"})
	msg := newRunnerMsg([]byte(`{}`), nil, "id")
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, _ := msg.GetAllMetadata()
	if len(meta) != 1 || meta["x"] != "" {
		t.Fatalf("expected masked metadata, got %v", meta)
	}
	r.Close()
}

func TestMetadataStartupValidationAndParseConfig(t *testing.T) {
	for _, key := range []string{"", "eb.foo", "EB-foo", "mcp.foo"} {
		if _, err := NewRunner(&RunnerConfig{Metadata: map[string]string{key: "1"}}); err == nil {
			t.Errorf("accepted key %q", key)
		}
	}
	if _, err := NewRunner(&RunnerConfig{Metadata: map[string]string{"x": "1"}, OptionalMetadata: []string{"no"}}); err == nil {
		t.Fatal("accepted unknown optional key")
	}
	for _, opts := range []map[string]any{{"metadata": map[string]any{"x": "$.x"}}, {"expression": "$", "metadata": map[string]any{"x": "$"}}} {
		cfg := new(RunnerConfig)
		if err := utils.ParseConfig(opts, cfg); (opts["metadata"] != nil && opts["expression"] == nil) != (err == nil) {
			t.Fatalf("ParseConfig %v err=%v", opts, err)
		}
	}
}

func TestMetadataExpressionsSeeIncomingSnapshot(t *testing.T) {
	r := metadataRunner(t, map[string]string{"copy": "$metadata.x", "x": "'new'"}, nil)
	defer r.Close()
	msg := newRunnerMsg([]byte(`{}`), map[string]string{"x": "old"}, "id")
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, _ := msg.GetAllMetadata()
	if meta["copy"] != "old" || meta["x"] != "new" {
		t.Fatalf("metadata=%v", meta)
	}
}

func TestMetadataErrorsRemoveSpoofedConfiguredKeys(t *testing.T) {
	cases := []struct {
		name string
		data []byte
		max  int
		expr string
	}{
		{"invalid json", []byte("{"), 0, "$.x"},
		{"oversized input", []byte(`{"x":1}`), 2, "$.x"},
		{"undefined", []byte(`{}`), 0, "$.missing"},
		{"null", []byte(`{"x":null}`), 0, "$.x"},
		{"object", []byte(`{"x":{}}`), 0, "$.x"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewRunner(&RunnerConfig{Metadata: map[string]string{"route": "'new'", "spoof": tc.expr}, MaxInputBytes: tc.max, Timeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			msg := newRunnerMsg(tc.data, map[string]string{"route": "spoof", "spoof": "spoof", "keep": "yes"}, "id")
			if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
				t.Fatal("expected error")
			}
			meta, _ := msg.GetMetadata()
			if meta["route"] != "" {
				t.Fatalf("configured key survived: %v", meta)
			}
			if meta["spoof"] != "" {
				t.Fatalf("configured key survived: %v", meta)
			}
			if meta["keep"] != "yes" {
				t.Fatalf("unconfigured key lost: %v", meta)
			}
		})
	}
}

func TestMetadataExposeMetadataFalse(t *testing.T) {
	r, err := NewRunner(&RunnerConfig{Metadata: map[string]string{"out": "$exists($metadata.secret)"}, ExposeMetadata: false, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	msg := newRunnerMsg([]byte(`{}`), map[string]string{"secret": "value"}, "id")
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	meta, _ := msg.GetAllMetadata()
	if meta["out"] != "false" {
		t.Fatalf("out=%q", meta["out"])
	}
}

func TestMetadataOptionalNullIsError(t *testing.T) {
	r := metadataRunner(t, map[string]string{"x": "$.x"}, []string{"x"})
	defer r.Close()
	msg := newRunnerMsg([]byte(`{"x":null}`), map[string]string{"x": "spoof"}, "id")
	err := r.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !message.IsPermanent(err) {
		t.Fatalf("err=%v", err)
	}
	meta, _ := msg.GetAllMetadata()
	if meta["x"] != "" {
		t.Fatalf("key survived: %v", meta)
	}
}

func TestMetadataMasksSourceKeysThroughAllMetadata(t *testing.T) {
	cases := []struct {
		name, expression string
		optional         bool
		data             []byte
		wantErr          bool
	}{
		{"optional undefined", "$.missing", true, []byte(`{}`), false},
		{"required undefined", "$.missing", false, []byte(`{}`), true},
		{"invalid json", "$.x", false, []byte("{"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			optional := []string(nil)
			if tc.optional {
				optional = []string{"route"}
			}
			r := metadataRunner(t, map[string]string{"route": tc.expression}, optional)
			defer r.Close()
			msg := newRunnerMsg(tc.data, map[string]string{"route": "source-spoof"}, "id")
			err := r.Process(context.Background(), message.NewRunnerInput(msg))
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v", err)
			}
			all, getErr := msg.GetAllMetadata()
			if getErr != nil {
				t.Fatal(getErr)
			}
			if all["route"] != "" {
				t.Fatalf("source metadata reappeared: %v", all)
			}
		})
	}
}

func TestMetadataRejectsNullPayloadAndOversizedExpression(t *testing.T) {
	r := metadataRunner(t, map[string]string{"x": "'ok'"}, nil)
	defer r.Close()
	msg := newRunnerMsg([]byte(`null`), map[string]string{"x": "source"}, "id")
	err := r.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !message.IsPermanent(err) {
		t.Fatalf("null payload err=%v", err)
	}
	all, _ := msg.GetAllMetadata()
	if all["x"] != "" {
		t.Fatalf("metadata=%v", all)
	}
	if _, err := NewRunner(&RunnerConfig{Metadata: map[string]string{"x": "'long expression'"}, MaxExprBytes: 5}); err == nil {
		t.Fatal("accepted oversized metadata expression")
	}
}

package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/flosch/pongo2/v8"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func newTestRunner(t *testing.T, cfg *RunnerConfig) *TemplateRunner {
	t.Helper()
	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r.(*TemplateRunner)
}

func process(t *testing.T, r *TemplateRunner, data string, metadata map[string]string) *message.RunnerMessage {
	t.Helper()
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(data), metadata))
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	return msg
}

func TestTemplateRunnerCanRebuildAfterClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	cfg := &RunnerConfig{Template: `{{ data.value }}`, MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100}
	for i := 0; i < 3; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		process(t, runner.(*TemplateRunner), `{"value":"ready"}`, nil)
		require.NoError(t, runner.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

func TestTemplateRunnerInlineAndLargeJSONInteger(t *testing.T) {
	r := newTestRunner(t, &RunnerConfig{Template: `{{ data.id }}`, MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100})
	msg := process(t, r, `{"id":123456789012345678901234567890}`, nil)
	got, _ := msg.GetData()
	if string(got) != "123456789012345678901234567890" {
		t.Fatalf("got %q", got)
	}
}

func TestTemplateRunnerFileIncludeAndPathGuards(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.tpl"), []byte(`A{% include "part.tpl" %}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "part.tpl"), []byte("B"), 0600); err != nil {
		t.Fatal(err)
	}
	r := newTestRunner(t, &RunnerConfig{Path: filepath.Join(dir, "main.tpl"), MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100})
	msg := process(t, r, `null`, nil)
	got, _ := msg.GetData()
	if string(got) != "AB" {
		t.Fatalf("got %q", got)
	}

	outside := filepath.Join(t.TempDir(), "outside.tpl")
	if err := os.WriteFile(outside, []byte("SECRET"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "escape.tpl")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../outside.tpl", "sub/../outside.tpl", "escape.tpl", "/etc/passwd"} {
		if err := os.WriteFile(filepath.Join(dir, "main.tpl"), []byte(`{% include "`+name+`" %}`), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := &RunnerConfig{Path: filepath.Join(dir, "main.tpl"), MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100}
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("include %q accepted", name)
		}
	}
}

func TestTemplateRunnerMetadataTextAndCredentialFiltering(t *testing.T) {
	r := newTestRunner(t, &RunnerConfig{Template: `{{ data }}|{{ metadata.visible }}|{{ metadata["Authorization"] }}|{{ metadata["set-cookie"] }}|{{ metadata["X-Api-Key"] }}`, InputFormat: "text", MetadataKey: "rendered", MaxSteps: 100, MaxOutputBytes: 200, MaxValueBytes: 200})
	msg := process(t, r, "hello", map[string]string{"visible": "yes", "Authorization": "secret", "set-cookie": "cookie", "X-Api-Key": "key"})
	metadata, _ := msg.GetMetadata()
	if got := metadata["rendered"]; got != "hello|yes|||" {
		t.Fatalf("rendered metadata %q", got)
	}
	data, _ := msg.GetData()
	if string(data) != "hello" {
		t.Fatalf("payload changed: %q", data)
	}
}

func TestTemplateRunnerInvalidJSONAndCanceledContext(t *testing.T) {
	r := newTestRunner(t, &RunnerConfig{Template: `{{ data }}`, MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100})
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("{bad"), nil))
	if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
		t.Fatal("invalid JSON accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Process(ctx, message.NewRunnerInput(msg)); err == nil {
		t.Fatal("canceled context accepted")
	}
}

func TestTemplateRunnerBansSSIMethodCallsAndInlineFileTags(t *testing.T) {
	for _, source := range []string{`{% ssi "/etc/passwd" %}`, `{% include "x" %}`, `{% extends "x" %}`, `{% import "x" x %}`} {
		if _, err := NewRunner(&RunnerConfig{Template: source, MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100}); err == nil {
			t.Errorf("template %q accepted", source)
		}
	}
	set := pongo2.NewSet("method-ban-test", pongo2.MustNewLocalFileSystemLoader("."))
	if err := configureSet(set, &RunnerConfig{MaxSteps: 10, MaxOutputBytes: 100, MaxValueBytes: 100}, false); err != nil {
		t.Fatal(err)
	}
	tpl, err := set.FromString(`{{ data.String }}`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tpl.Execute(pongo2.Context{"data": methodValue{}}); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("method call error = %v", err)
	}
}

type methodValue struct{}

func (methodValue) String() string { return "called" }

func TestTemplateRunnerLimits(t *testing.T) {
	tests := []struct {
		name, template       string
		steps, output, value int
		data                 string
	}{
		{"steps", `{% for x in "abc" %}{{ x }}{% endfor %}`, 1, 100, 100, `null`},
		{"output", `123456`, 100, 3, 100, `null`},
		{"value", `{{ "abc"|upper }}`, 100, 100, 2, `null`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newTestRunner(t, &RunnerConfig{Template: tt.template, MaxSteps: tt.steps, MaxOutputBytes: tt.output, MaxValueBytes: tt.value})
			msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(tt.data), nil))
			if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
				t.Fatal("limit was not enforced")
			}
		})
	}
}

func TestTemplateRunnerAutoescape(t *testing.T) {
	for _, tc := range []struct {
		escaped bool
		want    string
	}{{false, "<b>"}, {true, "&lt;b&gt;"}} {
		r := newTestRunner(t, &RunnerConfig{Template: `{{ data }}`, InputFormat: "text", Autoescape: tc.escaped, MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100})
		msg := process(t, r, "<b>", nil)
		got, _ := msg.GetData()
		if string(got) != tc.want {
			t.Errorf("escaped=%v: got %q", tc.escaped, got)
		}
	}
}

func TestTemplateRunnerInvalidConfig(t *testing.T) {
	for _, cfg := range []*RunnerConfig{
		{MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100},
		{Template: "x", Path: "x", MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100},
		{Template: "x", InputFormat: "yaml", MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100},
		{Template: "x", MaxOutputBytes: 100, MaxValueBytes: 100},
		{Template: "x", MaxSteps: 100, MaxValueBytes: 100},
		{Template: "x", MaxSteps: 100, MaxOutputBytes: 100},
	} {
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("accepted config %#v", cfg)
		}
	}
}

func TestTemplateRunnerConcurrent(t *testing.T) {
	r := newTestRunner(t, &RunnerConfig{Template: `{{ data.n }}`, MaxSteps: 100, MaxOutputBytes: 100, MaxValueBytes: 100})
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"n":7}`), nil))
			if err := r.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
				t.Error(err)
				return
			}
			got, _ := msg.GetData()
			if strings.TrimSpace(string(got)) != "7" {
				t.Errorf("got %q", got)
			}
		}()
	}
	wg.Wait()
}

func TestTemplateRunnerDefaultConfig(t *testing.T) {
	cfg := NewRunnerConfig().(*RunnerConfig)
	if cfg.InputFormat != "json" || cfg.MaxSteps != 100000 || cfg.MaxOutputBytes != 1048576 || cfg.MaxValueBytes != 65536 {
		t.Fatalf("unexpected defaults: %#v", cfg)
	}
}

func TestTemplateRunnerJSONNumbersBehaveAsNumbers(t *testing.T) {
	r := newTestRunner(t, &RunnerConfig{Template: `{{ data.n + 1 }}|{% if data.n > 5 %}gt{% endif %}|{% if data.n == 10 %}eq{% endif %}|{% if data.zero %}truthy{% endif %}|{{ data.items.0 * 2 }}|{% if data.f + data.f == 3 %}sum{% endif %}`, MaxSteps: 1000, MaxOutputBytes: 1000, MaxValueBytes: 1000})
	msg := process(t, r, `{"n":10,"zero":0,"items":[4],"f":1.5}`, nil)
	got, _ := msg.GetData()
	if string(got) != "11|gt|eq||8|sum" {
		t.Fatalf("got %q", got)
	}
}

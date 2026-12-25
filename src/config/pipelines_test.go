package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoadPipelineConfigurations(t *testing.T) {
	content := `restart:
  maxRestarts: 0
  window: 2m
  initialDelay: 3s
  maxDelay: 20s
pipelines:
  - name: first_pipe
    source: {type: cli}
    restart:
      maxDelay: 8s
  - name: second-pipe
    source: {type: http}
    runners: [{type: pass}]
`
	cfg, err := loadConfigContent(content, "yaml")
	if err != nil {
		t.Fatal(err)
	}
	resolved := cfg.ResolvePipelines()
	if len(resolved) != 2 {
		t.Fatalf("ResolvePipelines() returned %d pipelines", len(resolved))
	}
	if resolved[0].Name != "first_pipe" || resolved[0].Restart != (RestartSettings{MaxRestarts: 0, Window: 2 * time.Minute, InitialDelay: 3 * time.Second, MaxDelay: 8 * time.Second}) {
		t.Fatalf("first resolved pipeline = %#v", resolved[0])
	}
	if resolved[1].Name != "second-pipe" || resolved[1].Restart.MaxDelay != 20*time.Second || resolved[1].Restart.MaxRestarts != 0 {
		t.Fatalf("second resolved pipeline = %#v", resolved[1])
	}
	if resolved[0].Config.Pipelines != nil || resolved[0].Config.Source.Type != "cli" {
		t.Fatalf("resolved config was not flattened: %#v", resolved[0].Config)
	}

	path := filepath.Join(t.TempDir(), "pipelines.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	fromFile, err := loadConfigFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(fromFile.ResolvePipelines()) != 2 {
		t.Fatalf("file load resolved %d pipelines", len(fromFile.ResolvePipelines()))
	}
}

func TestPipelineEnvironmentOverrides(t *testing.T) {
	t.Setenv("EB_PIPELINES__0__SOURCE__OPTIONS__ADDRESS", "env-address")
	t.Setenv("EB_pipelines__0__source__trustTraceContext", "true")
	t.Setenv("EB_PIPELINES__0__WORKSPACE__TEMPDIR", "/env/tmp")
	t.Setenv("EB_PIPELINES__0__RUNNERS__1__OPTIONS__SUBJECT", "env-subject")
	t.Setenv("EB_PIPELINES__0__ONFAILURE__RUNNERS__0__OPTIONS__URL", "http://env.test")
	content := `pipelines:
- name: first
  source:
    type: http
    trustTraceContext: false
    options:
      address: file-address
      client.id: keep-dotted
  workspace:
    tempDir: /file/tmp
  runners:
  - type: pass
  - type: nats
    options:
      subject: file-subject
      sibling: keep
  onFailure:
    runners:
    - type: http
      options:
        url: http://file.test
        sibling: keep-failure
- name: second
  source: {type: cli}
`
	cfg, err := loadConfigContent(content, "yaml")
	require.NoError(t, err)
	require.Equal(t, "env-address", cfg.Pipelines[0].Source.Options["address"])
	require.Equal(t, "keep-dotted", cfg.Pipelines[0].Source.Options["client.id"])
	require.True(t, cfg.Pipelines[0].Source.TrustTraceContext)
	require.Equal(t, "/env/tmp", cfg.Pipelines[0].Workspace.TempDir)
	require.Equal(t, "env-subject", cfg.Pipelines[0].Runners[1].Options["subject"])
	require.Equal(t, "keep", cfg.Pipelines[0].Runners[1].Options["sibling"])
	require.Equal(t, "http://env.test", cfg.Pipelines[0].OnFailure.Runners[0].Options["url"])
	require.Equal(t, "keep-failure", cfg.Pipelines[0].OnFailure.Runners[0].Options["sibling"])
	require.Equal(t, "cli", string(cfg.Pipelines[1].Source.Type))
}

func TestPipelineEnvironmentOverridesRejectInvalidIndices(t *testing.T) {
	tests := []struct {
		name, key, content, want string
	}{
		{"nonnumeric", "EB_PIPELINES__first__SOURCE__TYPE", "pipelines:\n- name: first\n  source: {type: cli}\n", "invalid pipeline index"},
		{"negative", "EB_PIPELINES__-1__SOURCE__TYPE", "pipelines:\n- name: first\n  source: {type: cli}\n", "invalid pipeline index"},
		{"out of range", "EB_PIPELINES__1__SOURCE__TYPE", "pipelines:\n- name: first\n  source: {type: cli}\n", "pipeline index 1 out of range"},
		{"missing list", "EB_PIPELINES__0__SOURCE__TYPE", "source: {type: cli}\n", "configured pipelines list"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, "value")
			_, err := loadConfigContent(test.content, "yaml")
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestPipelineEnvironmentOverridesRejectTopLevelMix(t *testing.T) {
	t.Setenv("EB_SOURCE__OPTIONS__ADDRESS", "env-address")
	_, err := loadConfigContent("pipelines:\n- name: first\n  source: {type: cli}\n", "yaml")
	require.ErrorContains(t, err, "pipelines cannot be combined with top-level source")
}

func TestLegacyConfigResolvePipelinesAndRestartDefaults(t *testing.T) {
	cfg, err := loadConfigContent("source: {type: cli}\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	resolved := cfg.ResolvePipelines()
	if len(resolved) != 1 || resolved[0].Name != "" || resolved[0].Config != cfg {
		t.Fatalf("legacy resolution = %#v", resolved)
	}
	want := RestartSettings{MaxRestarts: 5, Window: 10 * time.Minute, InitialDelay: time.Second, MaxDelay: 30 * time.Second}
	if got := (&Config{}).ResolvePipelines()[0].Restart; got != want {
		t.Fatalf("zero-value restart settings = %#v, want %#v", got, want)
	}
	zeroWindow, err := loadConfigContent("restart: {window: 2m}\npipelines:\n- name: zero_window\n  source: {type: cli}\n  restart: {window: 0s}\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := zeroWindow.ResolvePipelines()[0].Restart.Window; got != 2*time.Minute {
		t.Fatalf("zero pipeline window = %s, want the inherited 2m", got)
	}
}

func TestPipelineConfigurationRejectsInvalidInput(t *testing.T) {
	valid := "pipelines:\n- name: good\n  source: {type: cli}\n"
	tests := []struct {
		name, content, want string
	}{
		{"empty list", "pipelines: []\n", "non-empty list"},
		{"missing name", "pipelines:\n- source: {type: cli}\n", "name is required"},
		{"invalid name", "pipelines:\n- name: Bad.Name\n  source: {type: cli}\n", "name must match"},
		{"duplicate names", valid + "- name: good\n  source: {type: cli}\n", "duplicated"},
		{"missing source", "pipelines:\n- name: good\n", "pipeline \"good\""},
		{"top-level source", valid + "source: {type: cli}\n", "top-level source"},
		{"top-level runners", valid + "runners: []\n", "top-level runners"},
		{"top-level afterReply", valid + "afterReply: {}\n", "top-level afterReply"},
		{"top-level onFailure", valid + "onFailure: {runners: [{type: http}]}\n", "top-level onFailure"},
		{"top-level deduplication", valid + "deduplication: {}\n", "top-level deduplication"},
		{"top-level workspace", valid + "workspace: {}\n", "top-level workspace"},
		{"negative max restarts", "pipelines:\n- name: bad\n  source: {type: cli}\n  restart: {maxRestarts: -1}\n", "maxRestarts cannot be negative"},
		{"negative root max restarts", "source: {type: cli}\nrestart: {maxRestarts: -1}\n", "restart.maxRestarts cannot be negative"},
		{"negative restart duration", "pipelines:\n- name: bad\n  source: {type: cli}\n  restart: {window: -1s}\n", "durations cannot be negative"},
		{"restart delay order", "pipelines:\n- name: bad\n  source: {type: cli}\n  restart: {initialDelay: 5s, maxDelay: 1s}\n", "maxDelay cannot be less"},
		{"root restart delay order", "source: {type: cli}\nrestart: {initialDelay: 40s}\n", "restart.maxDelay cannot be less"},
		{"negative afterReply", "pipelines:\n- name: bad\n  source: {type: cli}\n  afterReply: {workers: -1}\n", "pipeline \"bad\""},
		{"invalid onFailure key", "pipelines:\n- name: bad\n  source: {type: cli}\n  onFailure: {runners: [{type: http, onError: drop}]}\n", "pipeline \"bad\""},
		{"negative deduplication", "pipelines:\n- name: bad\n  source: {type: cli}\n  deduplication: {ttl: -1s}\n", "pipeline \"bad\""},
		{"unknown pipeline key", "pipelines:\n- name: bad\n  source: {type: cli}\n  mystery: true\n", "mystery"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := loadConfigContent(test.content, "yaml")
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("loadConfigContent() error = %v, want substring %q", err, test.want)
			}
		})
	}
}

package bridge

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/stretchr/testify/require"
)

// useConnectorPlugins skips the test when the connector plugins are not built. CI sets
// EVENTS_BRIDGE_REQUIRE_PLUGINS, so that a missing plugin fails there.
func useConnectorPlugins(t *testing.T) {
	t.Helper()
	for _, name := range []string{"http", "redis", "function", "filesystem", "es5"} {
		if _, err := os.Stat(connectorPlugin(t, name)); os.IsNotExist(err) && os.Getenv("EVENTS_BRIDGE_REQUIRE_PLUGINS") == "" {
			t.Skip("connector plugins are not built; run task build")
		} else {
			require.NoError(t, err)
		}
	}
	if raceEnabled {
		t.Skip("bin/connectors plugins are built without -race, and plugin.Open rejects them in a race-built test binary")
	}
}

func connectorPlugin(t *testing.T, name string) string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("../../bin/connectors", name+".so"))
	require.NoError(t, err)
	return path
}

func useValidationPlugins(t *testing.T) {
	t.Helper()
	useConnectorPlugins(t)
	exe, err := os.Executable()
	require.NoError(t, err)
	link := filepath.Join(filepath.Dir(exe), "connectors")
	require.NoError(t, os.Symlink(filepath.Dir(connectorPlugin(t, "http")), link))
	t.Cleanup(func() { require.NoError(t, os.Remove(link)) })
}

func offlineConfig(t *testing.T) *config.Config {
	t.Helper()
	dir := t.TempDir()
	return &config.Config{
		Source: connectors.SourceConfig{Type: "http", Options: map[string]any{
			"address": "127.0.0.1:8080",
		}},
		Services: []connectors.ServiceConfig{{Name: "cache", Type: "redis", Options: map[string]any{
			"address": "127.0.0.1:1",
		}}},
		Runners: []connectors.RunnerConfig{
			{Type: "http", Options: map[string]any{"url": "http://127.0.0.1:1"}},
			{Type: "function", Options: map[string]any{
				"name": "hello",
				"source": map[string]any{
					"type": "filesystem", "options": map[string]any{"path": filepath.Join(dir, "missing")},
				},
			}},
			{Type: "pass"},
		},
		AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{
			{Type: "http", Options: map[string]any{"url": "http://127.0.0.1:1"}},
		}},
		Dashboard: config.DashboardConfig{Enabled: true, DatabasePath: filepath.Join(dir, "dashboard.sqlite")},
		Telemetry: config.TelemetryConfig{
			Metrics: telemetry.MetricsConfig{Enabled: true, Endpoint: "http://127.0.0.1:1"},
			Traces:  telemetry.TracesConfig{Enabled: true, Endpoint: "http://127.0.0.1:1"},
		},
	}
}

func TestValidateOffline(t *testing.T) {
	useValidationPlugins(t)
	cfg := offlineConfig(t)
	require.NoError(t, Validate(cfg))
	entries, err := os.ReadDir(filepath.Dir(cfg.Dashboard.DatabasePath))
	require.NoError(t, err)
	require.Empty(t, entries, "validation must not create release or dashboard files")
}

func TestValidateAcceptsRunnerAndServiceSettingsAllowedAtStartup(t *testing.T) {
	useValidationPlugins(t)
	cfg := offlineConfig(t)
	cfg.Services[0].Name = ""
	cfg.Runners = []connectors.RunnerConfig{
		{Type: "pass", Routines: -1, OnError: "other", Retry: connectors.RunnerRetryConfig{MaxAttempts: 11}, Services: map[string]connectors.RunnerServiceGrant{"ignored": {Ref: "missing"}}},
		{Type: "es5", Options: map[string]any{"path": "script.js"}, Services: map[string]connectors.RunnerServiceGrant{"cache": {Ref: ""}}},
	}
	require.NoError(t, Validate(cfg))

	cfg.AfterReply.Runners[0].OnError = "other"
	require.ErrorContains(t, Validate(cfg), "OnError")
}

func TestValidateCollectsErrors(t *testing.T) {
	useValidationPlugins(t)
	cfg := offlineConfig(t)
	cfg.Source.Options["unknownSource"] = true
	cfg.Services[0].Options["unknownService"] = true
	cfg.Services = append(cfg.Services, cfg.Services[0])
	cfg.Runners[0].Options["unknownRunner"] = true
	cfg.Runners[0].IfExpr = "("
	cfg.Runners[0].FilterExpr = ")"
	cfg.Runners[0].Route = &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "invalid"}}
	cfg.Runners[0].Services = map[string]connectors.RunnerServiceGrant{"missing": {Ref: "unknown", Operations: []string{"get"}}}
	cfg.Runners[1].Options["source"] = map[string]any{
		"type": "filesystem", "options": map[string]any{"path": "/missing", "unknownBuildSource": true},
	}
	cfg.Runners = append(cfg.Runners, connectors.RunnerConfig{Type: "missing-plugin"})
	cfg.Runners[2].Route = &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "also-invalid"}}
	cfg.Telemetry.Metrics.ExportInterval = "-1s"
	cfg.Telemetry.Traces.Protocol = "invalid"
	cfg.Dashboard.Retention = "invalid"
	cfg.AfterReply.Runners[0].Options["unknownAfterReply"] = true
	cfg.AfterReply.Runners[0].Routines = 2

	err := Validate(cfg)
	require.Error(t, err)
	for _, expected := range []string{
		"source (http)", "unknownSource",
		"service \"cache\" (redis)", "unknownService", "duplicate service name",
		"runner 0 (http)", "unknownRunner", "ifExpr", "filterExpr", "runner routes",
		"references unknown service", "runner 1 (function) source (filesystem)", "unknownBuildSource",
		"path pattern \"also-invalid\"", "path pattern \"invalid\"",
		"telemetry.metrics", "telemetry.traces", "dashboard retention",
		"runner 3 (missing-plugin)", "afterReply runner 0 (http)", "unknownAfterReply", "cannot set route or routines",
	} {
		require.ErrorContains(t, err, expected)
	}
}

func TestValidateCoreEventComponents(t *testing.T) {
	pipelines := func(topic string) *config.Config {
		return &config.Config{Pipelines: []config.PipelineConfig{{
			Name:    "consumer",
			Source:  connectors.SourceConfig{Type: "internal", Options: map[string]any{"topic": topic}},
			Runners: []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": topic}}},
		}}}
	}
	if err := Validate(pipelines("orders")); err != nil {
		t.Fatalf("core event components must not load plugins: %v", err)
	}
	err := Validate(pipelines("Orders"))
	if err == nil || !strings.Contains(err.Error(), "source (internal)") || !strings.Contains(err.Error(), "runner 0 (emit)") {
		t.Fatalf("expected both option errors, got %v", err)
	}
}

func TestValidateAfterReplyRejectsNegativeLimitsAndRunnerRouting(t *testing.T) {
	cfg := &config.AfterReplyConfig{
		Workers:   -1,
		QueueSize: 2,
		Timeout:   -time.Second,
		Runners:   []connectors.RunnerConfig{{Type: "pass", Routines: 2}},
	}
	err := validateAfterReply(cfg, nil)
	if err == nil {
		t.Fatal("validateAfterReply accepted negative limits and runner routines")
	}
	for _, want := range []string{"cannot be negative", "cannot set route or routines"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("validateAfterReply error %q does not contain %q", err, want)
		}
	}
}

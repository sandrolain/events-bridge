package config

import "testing"

func TestLoadConfigContentMetricsSettingsAndEnvironmentOverrides(t *testing.T) {
	t.Setenv("EB_TELEMETRY__METRICS__ENABLED", "true")
	t.Setenv("EB_TELEMETRY__METRICS__ENDPOINT", "https://metrics.example/v1/metrics")
	t.Setenv("EB_TELEMETRY__METRICS__SERVICENAME", "environment-service")
	t.Setenv("EB_TELEMETRY__METRICS__EXPORTINTERVAL", "60s")
	t.Setenv("EB_TELEMETRY__METRICS__EXPORTTIMEOUT", "8s")
	t.Setenv("EB_TELEMETRY__METRICS__SHUTDOWNTIMEOUT", "4s")

	cfg, err := loadConfigContent(`source:
  type: http
telemetry:
  metrics:
    enabled: false
    endpoint: http://old-collector/v1/metrics
    serviceName: events-bridge
    exportInterval: 30s
    exportTimeout: 5s
    shutdownTimeout: 3s
`, "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Telemetry.Metrics.Enabled {
		t.Fatal("metrics.enabled = false; want environment override true")
	}
	if cfg.Telemetry.Metrics.Endpoint != "https://metrics.example/v1/metrics" {
		t.Fatalf("metrics.endpoint = %q; want environment override", cfg.Telemetry.Metrics.Endpoint)
	}
	if cfg.Telemetry.Metrics.ServiceName != "environment-service" || cfg.Telemetry.Metrics.ExportInterval != "60s" || cfg.Telemetry.Metrics.ExportTimeout != "8s" || cfg.Telemetry.Metrics.ShutdownTimeout != "4s" {
		t.Fatalf("metrics settings = %+v; want environment overrides", cfg.Telemetry.Metrics)
	}
}

func TestLoadConfigContentMetricsJSONEnvironmentOverridesPreserveOtherFields(t *testing.T) {
	t.Setenv("EB_TELEMETRY__METRICS__SERVICENAME", "json-environment-service")
	t.Setenv("EB_TELEMETRY__METRICS__EXPORTINTERVAL", "75s")
	cfg, err := loadConfigContent(`{"source":{"type":"http"},"telemetry":{"metrics":{"enabled":true,"endpoint":"http://collector/v1/metrics","serviceName":"bridge-json","exportInterval":"45s","exportTimeout":"4s","shutdownTimeout":"2s"}}}`, "json")
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.Telemetry.Metrics
	if !got.Enabled || got.Endpoint != "http://collector/v1/metrics" || got.ServiceName != "json-environment-service" || got.ExportInterval != "75s" || got.ExportTimeout != "4s" || got.ShutdownTimeout != "2s" {
		t.Fatalf("metrics settings = %+v; want environment overrides and original values for untouched fields", got)
	}
}

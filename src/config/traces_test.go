package config

import "testing"

func TestLoadConfigContentTraceSettingsAndEnvironmentOverrides(t *testing.T) {
	t.Setenv("EB_TELEMETRY__TRACES__ENABLED", "true")
	t.Setenv("EB_TELEMETRY__TRACES__PROTOCOL", "grpc")
	t.Setenv("EB_TELEMETRY__TRACES__ENDPOINT", "collector.example:4317")
	t.Setenv("EB_TELEMETRY__TRACES__SAMPLINGRATIO", "0.4")
	t.Setenv("EB_TELEMETRY__TRACES__SHUTDOWNTIMEOUT", "8s")
	t.Setenv("EB_SOURCE__TRUSTTRACECONTEXT", "true")
	cfg, err := loadConfigContent(`source:
  type: http
  trustTraceContext: false
telemetry:
  traces:
    enabled: false
    protocol: http
    samplingRatio: 1.0
    shutdownTimeout: 5s
`, "yaml")
	if err != nil {
		t.Fatal(err)
	}
	traces := cfg.Telemetry.Traces
	if !traces.Enabled || traces.Protocol != "grpc" || traces.Endpoint != "collector.example:4317" || traces.ShutdownTimeout != "8s" {
		t.Fatalf("unexpected trace configuration: %+v", traces)
	}
	if traces.SamplingRatio == nil || *traces.SamplingRatio != 0.4 {
		t.Fatalf("sampling ratio = %v, want 0.4", traces.SamplingRatio)
	}
	if !cfg.Source.TrustTraceContext {
		t.Fatal("source trustTraceContext environment override was not applied")
	}
}

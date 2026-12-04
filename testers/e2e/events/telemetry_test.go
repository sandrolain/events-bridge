//go:build e2e

package eventse2e

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/stretchr/testify/require"
	metricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	otlpmetricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

func testOTLPMetricsPipeline(t *testing.T, binary string) {
	requests := make(chan *metricsv1.ExportMetricsServiceRequest, 16)
	var requestCount atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		if r.URL.Path != "/v1/metrics" {
			http.Error(w, "unexpected OTLP path", http.StatusNotFound)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read OTLP request", http.StatusBadRequest)
			return
		}
		request := &metricsv1.ExportMetricsServiceRequest{}
		if err := proto.Unmarshal(body, request); err != nil {
			http.Error(w, "decode OTLP request", http.StatusBadRequest)
			return
		}
		select {
		case requests <- request:
		default:
		}
		response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
		if err != nil {
			http.Error(w, "encode OTLP response", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(response)
	}))
	t.Cleanup(receiver.Close)
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", receiver.URL+"/v1/metrics")

	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			before := requestCount.Load()
			address := httpAddress(t)
			cfg := config.Config{
				Source: connectors.SourceConfig{
					Type: "http", Reply: true,
					Options: map[string]any{"address": address, "method": "POST", "path": "/events"},
				},
				Runners: []connectors.RunnerConfig{transform(`{"value": $uppercase(value)}`)},
			}
			if enabled {
				cfg.Telemetry.Metrics = telemetry.MetricsConfig{
					Enabled: true, Endpoint: receiver.URL + "/v1/metrics", ServiceName: "events-bridge-e2e",
					ExportInterval: "100ms", ExportTimeout: "50ms", ShutdownTimeout: "1s",
				}
			}
			startBridge(t, binary, cfg)
			waitHTTPSource(t, address)
			status, _, body := sendHTTPEvent(t, "http://"+address+"/events", "json", []byte(`{"value":"metrics"}`))
			require.Equal(t, http.StatusOK, status)
			require.JSONEq(t, `{"value":"METRICS"}`, string(body))

			if !enabled {
				time.Sleep(300 * time.Millisecond)
				require.Equal(t, before, requestCount.Load(), "disabled bridge exported despite OTEL endpoint environment")
				return
			}

			request := takeMetricsRequest(t, requests)
			metrics := make(map[string]*otlpmetricsv1.Metric)
			var serviceName string
			for _, resourceMetrics := range request.GetResourceMetrics() {
				for _, attribute := range resourceMetrics.GetResource().GetAttributes() {
					if attribute.GetKey() == "service.name" {
						serviceName = attribute.GetValue().GetStringValue()
					}
				}
				for _, scope := range resourceMetrics.GetScopeMetrics() {
					for _, metric := range scope.GetMetrics() {
						metrics[metric.GetName()] = metric
					}
				}
			}
			require.Equal(t, "events-bridge-e2e", serviceName)
			for _, metricName := range []string{
				"eventsbridge.runner.calls",
				"eventsbridge.runner.duration",
				"eventsbridge.runner.in_flight",
				"eventsbridge.runner.outcomes",
				"eventsbridge.pipeline.duration",
				"eventsbridge.settlement.outcomes",
			} {
				require.Contains(t, metrics, metricName)
			}
			require.Equal(t, "s", metrics["eventsbridge.runner.duration"].GetUnit())
			require.Equal(t, "s", metrics["eventsbridge.pipeline.duration"].GetUnit())
			assertE2EMetricAttributes(t, metrics["eventsbridge.runner.calls"], map[string]string{
				"runner_index": "0", "runner_type": "jsonata",
			})
			assertE2EMetricAttributes(t, metrics["eventsbridge.runner.outcomes"], map[string]string{
				"runner_index": "0", "runner_type": "jsonata", "outcome": "succeeded",
			})
			assertE2EMetricAttributes(t, metrics["eventsbridge.pipeline.duration"], map[string]string{
				"outcome": "completed",
			})
			assertE2EMetricAttributes(t, metrics["eventsbridge.settlement.outcomes"], map[string]string{
				"source_type": "http", "operation": "ack", "capability": "supported", "result": "succeeded",
			})
		})
	}

	t.Run("idle shutdown with metrics enabled", func(t *testing.T) {
		address := httpAddress(t)
		cfg := config.Config{
			Source: connectors.SourceConfig{
				Type:    "http",
				Options: map[string]any{"address": address, "method": "POST", "path": "/events"},
			},
			Telemetry: config.TelemetryConfig{Metrics: telemetry.MetricsConfig{
				Enabled: true, Endpoint: receiver.URL + "/v1/metrics", ServiceName: "events-bridge-e2e-idle",
				ExportInterval: "1h", ExportTimeout: "200ms", ShutdownTimeout: "250ms",
			}},
		}
		process := startBridgeProcess(t, binary, cfg)
		waitHTTPSource(t, address)
		process.stop(t, syscall.SIGTERM)
		logBytes, err := os.ReadFile(process.logPath)
		require.NoError(t, err)
		log := string(logBytes)
		require.NotContains(t, log, "source message drain did not complete")
		require.NotContains(t, log, "failed to close source")
		require.NotContains(t, log, "close error")
	})
}

func takeMetricsRequest(t *testing.T, requests <-chan *metricsv1.ExportMetricsServiceRequest) *metricsv1.ExportMetricsServiceRequest {
	t.Helper()
	deadline := time.After(eventTimeout)
	for {
		select {
		case request := <-requests:
			if hasE2EMetric(request, "eventsbridge.settlement.outcomes") {
				return request
			}
		case <-deadline:
			t.Fatal("bridge did not export the fixture settlement metrics")
			return nil
		}
	}
}

func hasE2EMetric(request *metricsv1.ExportMetricsServiceRequest, name string) bool {
	for _, resourceMetrics := range request.GetResourceMetrics() {
		for _, scope := range resourceMetrics.GetScopeMetrics() {
			for _, metric := range scope.GetMetrics() {
				if metric.GetName() == name {
					return true
				}
			}
		}
	}
	return false
}

func assertE2EMetricAttributes(t *testing.T, metric *otlpmetricsv1.Metric, expected map[string]string) {
	t.Helper()
	require.NotNil(t, metric)
	var values []*commonv1.KeyValue
	if sum := metric.GetSum(); sum != nil && len(sum.GetDataPoints()) > 0 {
		values = sum.GetDataPoints()[0].GetAttributes()
	} else if histogram := metric.GetHistogram(); histogram != nil && len(histogram.GetDataPoints()) > 0 {
		values = histogram.GetDataPoints()[0].GetAttributes()
	}
	attributes := make(map[string]string, len(values))
	for _, attribute := range values {
		switch value := attribute.GetValue().GetValue().(type) {
		case *commonv1.AnyValue_StringValue:
			attributes[attribute.GetKey()] = value.StringValue
		case *commonv1.AnyValue_IntValue:
			attributes[attribute.GetKey()] = strconv.FormatInt(value.IntValue, 10)
		}
	}
	for key, value := range expected {
		require.Equalf(t, value, attributes[key], "metric %s attribute %s", metric.GetName(), key)
	}
	for _, forbidden := range []string{"message_id", "payload", "error", "url"} {
		require.NotContains(t, attributes, forbidden)
	}
}

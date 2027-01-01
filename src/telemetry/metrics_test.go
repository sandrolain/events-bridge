package telemetry

import (
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	otlpmetricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

func TestNewMetricsDisabledDoesNotExportEvenWithOTLPEnvironment(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", server.URL+"/v1/metrics")

	observer, shutdown, err := NewMetrics(MetricsConfig{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if observer.Enabled() {
		t.Fatal("disabled observer reports enabled")
	}
	observer.RunnerCall(0, "http", time.Second)
	observer.RunnerInFlight(0, "http", 1)
	observer.RunnerOutcome(0, "http", "succeeded")
	observer.PipelineDuration("completed", time.Second)
	observer.Settlement("http", "ack", "supported", "succeeded")
	if err := shutdown(); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("disabled metrics made %d export requests; want 0", got)
	}
}

func TestNewMetricsExportsOTLPAndServiceResource(t *testing.T) {
	var exported atomic.Pointer[metricsv1.ExportMetricsServiceRequest]
	var environmentRequests atomic.Int32
	environmentServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		environmentRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer environmentServer.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/metrics" {
			t.Errorf("export path = %q; want /v1/metrics", r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read export request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		request := &metricsv1.ExportMetricsServiceRequest{}
		if err := proto.Unmarshal(body, request); err != nil {
			t.Errorf("decode OTLP request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		exported.Store(request)
		w.Header().Set("Content-Type", "application/x-protobuf")
		response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
		if err != nil {
			t.Errorf("encode OTLP response: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(response)
	}))
	defer server.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", environmentServer.URL+"/v1/metrics")
	t.Setenv("OTEL_SERVICE_NAME", "environment-service")

	observer, shutdown, err := NewMetrics(MetricsConfig{
		Enabled:         true,
		Endpoint:        server.URL + "/v1/metrics",
		ServiceName:     "test-bridge",
		ExportInterval:  "1h",
		ExportTimeout:   "2s",
		ShutdownTimeout: "2s",
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if !observer.Enabled() {
		t.Fatal("enabled observer reports disabled")
	}
	for _, duration := range []time.Duration{20 * time.Millisecond, 200 * time.Millisecond, 2 * time.Second} {
		observer.RunnerCall(2, "http", duration)
		observer.PipelineDuration("completed", duration)
	}
	observer.RunnerInFlight(2, "http", 1)
	observer.RunnerInFlight(2, "http", -1)
	NewCompositeObserver(observer).(RunnerWaitObserver).RunnerWaiting(2, "http", 1)
	observer.RunnerOutcome(2, "http", "succeeded")
	observer.Settlement("nats", "ack", "supported", "succeeded")
	afterReply := observer.(AfterReplyObserver)
	afterReply.AfterReplyOutcome("unbounded")
	afterReply.AfterReplyQueueDepth(1)
	boundary := observer.(BoundaryObserver)
	boundary.EventAdmitted()
	boundary.Publication("succeeded")
	if err := shutdown(); err != nil {
		t.Fatal(err)
	}

	request := exported.Load()
	if request == nil {
		t.Fatal("shutdown did not export accumulated metrics")
	}
	var serviceName string
	metricNames := make(map[string]bool)
	metricsByName := make(map[string]*otlpmetricsv1.Metric)
	for _, resourceMetrics := range request.GetResourceMetrics() {
		for _, attribute := range resourceMetrics.GetResource().GetAttributes() {
			if attribute.GetKey() == "service.name" {
				serviceName = attribute.GetValue().GetStringValue()
			}
		}
		for _, scope := range resourceMetrics.GetScopeMetrics() {
			for _, metric := range scope.GetMetrics() {
				metricNames[metric.GetName()] = true
				metricsByName[metric.GetName()] = metric
			}
		}
	}
	if serviceName != "test-bridge" {
		t.Fatalf("service.name = %q; want test-bridge", serviceName)
	}
	for _, name := range []string{
		"eventsbridge.after_reply.outcomes",
		"eventsbridge.after_reply.queue.depth",
		"eventsbridge.runner.calls",
		"eventsbridge.runner.duration",
		"eventsbridge.runner.in_flight",
		"eventsbridge.runner.waiting",
		"eventsbridge.runner.outcomes",
		"eventsbridge.pipeline.admitted",
		"eventsbridge.pipeline.duration",
		"eventsbridge.publication.outcomes",
		"eventsbridge.settlement.outcomes",
	} {
		if !metricNames[name] {
			t.Errorf("export omitted metric %q", name)
		}
	}
	if got := metricsByName["eventsbridge.runner.duration"].GetUnit(); got != "s" {
		t.Errorf("runner duration unit = %q; want s", got)
	}
	if got := metricsByName["eventsbridge.pipeline.duration"].GetUnit(); got != "s" {
		t.Errorf("pipeline duration unit = %q; want s", got)
	}
	assertMetricAttributes(t, metricsByName["eventsbridge.after_reply.outcomes"], map[string]string{"outcome": "unknown"})
	assertMetricAttributes(t, metricsByName["eventsbridge.runner.waiting"], map[string]string{"runner_index": "2", "runner_type": "http"})
	assertDurationHistogramBuckets(t, metricsByName["eventsbridge.runner.duration"])
	assertDurationHistogramBuckets(t, metricsByName["eventsbridge.pipeline.duration"])
	assertMetricAttributes(t, metricsByName["eventsbridge.runner.calls"], map[string]string{
		"runner_index": "2",
		"runner_type":  "http",
	})
	assertMetricAttributes(t, metricsByName["eventsbridge.settlement.outcomes"], map[string]string{
		"source_type": "nats",
		"operation":   "ack",
		"capability":  "supported",
		"result":      "succeeded",
	})
	if got := environmentRequests.Load(); got != 0 {
		t.Fatalf("environment endpoint received %d requests; application endpoint should take precedence", got)
	}
}

func assertDurationHistogramBuckets(t *testing.T, metric *otlpmetricsv1.Metric) {
	t.Helper()
	if metric == nil || metric.GetHistogram() == nil || len(metric.GetHistogram().GetDataPoints()) != 1 {
		t.Fatalf("duration metric = %v; want one histogram data point", metric)
	}
	point := metric.GetHistogram().GetDataPoints()[0]
	wantBounds := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	if !slices.Equal(point.GetExplicitBounds(), wantBounds) {
		t.Fatalf("%s explicit bounds = %v; want %v", metric.GetName(), point.GetExplicitBounds(), wantBounds)
	}
	if point.GetCount() != 3 || len(point.GetBucketCounts()) != len(wantBounds)+1 {
		t.Fatalf("%s histogram count/buckets = %d/%v; want count 3 and %d buckets", metric.GetName(), point.GetCount(), point.GetBucketCounts(), len(wantBounds)+1)
	}
	// With inclusive upper bounds, 20 ms, 200 ms and 2 s land in (10,25] ms,
	// (100,250] ms and (1,2.5] s respectively.
	for _, index := range []int{2, 5, 8} {
		if point.GetBucketCounts()[index] != 1 {
			t.Errorf("%s bucket %d count = %d; want 1", metric.GetName(), index, point.GetBucketCounts()[index])
		}
	}
	for index, count := range point.GetBucketCounts() {
		if index != 2 && index != 5 && index != 8 && count != 0 {
			t.Errorf("%s unexpected bucket %d count = %d", metric.GetName(), index, count)
		}
	}
}

func assertMetricAttributes(t *testing.T, metric *otlpmetricsv1.Metric, expected map[string]string) {
	t.Helper()
	if metric == nil {
		t.Fatal("metric is missing")
	}
	var attributes map[string]string
	if sum := metric.GetSum(); sum != nil && len(sum.GetDataPoints()) > 0 {
		attributes = otlpAttributes(sum.GetDataPoints()[0].GetAttributes())
	} else if histogram := metric.GetHistogram(); histogram != nil && len(histogram.GetDataPoints()) > 0 {
		attributes = otlpAttributes(histogram.GetDataPoints()[0].GetAttributes())
	} else {
		t.Fatalf("metric %q has no numeric or histogram data point", metric.GetName())
	}
	for key, value := range expected {
		if got := attributes[key]; got != value {
			t.Errorf("metric %q attribute %q = %q; want %q", metric.GetName(), key, got, value)
		}
	}
	for _, forbidden := range []string{"message_id", "payload", "error", "url"} {
		if _, ok := attributes[forbidden]; ok {
			t.Errorf("metric %q contains unbounded attribute %q", metric.GetName(), forbidden)
		}
	}
}

func otlpAttributes(values []*commonv1.KeyValue) map[string]string {
	attributes := make(map[string]string, len(values))
	for _, value := range values {
		var rendered string
		switch typed := value.GetValue().GetValue().(type) {
		case *commonv1.AnyValue_StringValue:
			rendered = typed.StringValue
		case *commonv1.AnyValue_IntValue:
			rendered = strconv.FormatInt(typed.IntValue, 10)
		}
		attributes[value.GetKey()] = rendered
	}
	return attributes
}

func TestNewMetricsUsesSignalEndpointAndGenericEndpointFallback(t *testing.T) {
	var signalRequests atomic.Int32
	var genericRequests atomic.Int32
	signalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/custom/metrics" {
			t.Errorf("signal endpoint path = %q; want supplied path /custom/metrics", r.URL.Path)
		}
		signalRequests.Add(1)
		writeEmptyOTLPResponse(t, w)
	}))
	defer signalServer.Close()
	genericServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/metrics" {
			t.Errorf("generic endpoint path = %q; want /v1/metrics", r.URL.Path)
		}
		genericRequests.Add(1)
		writeEmptyOTLPResponse(t, w)
	}))
	defer genericServer.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", signalServer.URL+"/custom/metrics")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", genericServer.URL)

	observer, shutdown, err := NewMetrics(MetricsConfig{Enabled: true, ExportInterval: "1h", ExportTimeout: "2s"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	observer.RunnerOutcome(0, "http", "succeeded")
	if err := shutdown(); err != nil {
		t.Fatal(err)
	}
	if signalRequests.Load() == 0 || genericRequests.Load() != 0 {
		t.Fatalf("signal requests=%d generic requests=%d; want signal-specific endpoint only", signalRequests.Load(), genericRequests.Load())
	}
}

func writeEmptyOTLPResponse(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	w.Header().Set("Content-Type", "application/x-protobuf")
	response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
	if err != nil {
		t.Errorf("encode OTLP response: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(response)
}

func TestNewMetricsRejectsInvalidEnabledConfiguration(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	tests := []struct {
		name string
		cfg  MetricsConfig
		want string
	}{
		{name: "missing endpoint", cfg: MetricsConfig{Enabled: true}, want: "no endpoint"},
		{name: "invalid endpoint", cfg: MetricsConfig{Enabled: true, Endpoint: "ftp://collector/metrics"}, want: "valid HTTP or HTTPS"},
		{name: "invalid interval", cfg: MetricsConfig{Enabled: true, Endpoint: "http://collector/v1/metrics", ExportInterval: "0s"}, want: "positive duration"},
		{name: "timeout exceeds interval", cfg: MetricsConfig{Enabled: true, Endpoint: "http://collector/v1/metrics", ExportInterval: "1s", ExportTimeout: "2s"}, want: "must not exceed"},
		{name: "invalid shutdown timeout", cfg: MetricsConfig{Enabled: true, Endpoint: "http://collector/v1/metrics", ShutdownTimeout: "-1s"}, want: "positive duration"},
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := NewMetrics(test.cfg, logger)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("NewMetrics() error = %v; want text %q", err, test.want)
			}
		})
	}
}

func TestNewMetricsHonorsTLSCertificateAndOTLPHeaders(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("api-key"); got != "test-secret" {
			t.Errorf("api-key header = %q; want configured environment value", got)
		}
		requests.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
		if err != nil {
			t.Errorf("encode OTLP response: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(response)
	}))
	defer server.Close()
	certificatePath := filepath.Join(t.TempDir(), "collector-ca.pem")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(certificatePath, certificate, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", certificatePath)
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "api-key=test-secret")

	observer, shutdown, err := NewMetrics(MetricsConfig{
		Enabled:         true,
		Endpoint:        server.URL + "/v1/metrics",
		ExportInterval:  "1h",
		ExportTimeout:   "2s",
		ShutdownTimeout: "2s",
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	observer.RunnerOutcome(0, "http", "succeeded")
	if err := shutdown(); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got == 0 {
		t.Fatal("TLS collector received no metrics request")
	}
}

func TestNewMetricsRecoversAfterCollectorFailure(t *testing.T) {
	var requests atomic.Int32
	var failures atomic.Int32
	var successes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		if failures.Load() == 0 {
			failures.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		successes.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
		if err != nil {
			t.Errorf("encode OTLP response: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(response)
	}))
	defer server.Close()
	observer, shutdown, err := NewMetrics(MetricsConfig{
		Enabled:         true,
		Endpoint:        server.URL + "/v1/metrics",
		ExportInterval:  "100ms",
		ExportTimeout:   "50ms",
		ShutdownTimeout: "1s",
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	observer.RunnerOutcome(0, "http", "succeeded")
	deadline := time.Now().Add(3 * time.Second)
	for successes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if failures.Load() == 0 || successes.Load() == 0 || requests.Load() < 2 {
		t.Fatalf("collector requests=%d failures=%d successes=%d; want failure followed by recovery", requests.Load(), failures.Load(), successes.Load())
	}
	if err := shutdown(); err != nil {
		t.Fatal(err)
	}
}

func TestNewMetricsShutdownHonorsConfiguredTimeout(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-started:
		default:
			close(started)
		}
		time.Sleep(300 * time.Millisecond)
		writeEmptyOTLPResponse(t, w)
	}))
	defer server.Close()

	observer, shutdown, err := NewMetrics(MetricsConfig{
		Enabled:         true,
		Endpoint:        server.URL + "/v1/metrics",
		ExportInterval:  "1h",
		ExportTimeout:   "5s",
		ShutdownTimeout: "100ms",
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	observer.RunnerOutcome(0, "http", "succeeded")

	startedAt := time.Now()
	shutdownErr := shutdown()
	elapsed := time.Since(startedAt)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not attempt a final export")
	}
	if shutdownErr == nil {
		t.Fatal("shutdown succeeded although the collector never responded")
	}
	if elapsed > time.Second {
		t.Fatalf("shutdown took %s; want it bounded by the 100ms setting", elapsed)
	}
}

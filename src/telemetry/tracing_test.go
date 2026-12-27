package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type blockingExporter struct{}

func (blockingExporter) ExportSpans(ctx context.Context, _ []sdktrace.ReadOnlySpan) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestPipelineTelemetryAddsNameOnlyForNamedPipeline(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	base, err := newMetrics(provider, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute, time.Second, time.Second)
	require.NoError(t, err)
	named := base.ForPipeline("orders")
	named.PipelineDuration("completed", time.Second)
	named.PipelineRestart("orders")
	named.PipelineState("orders", "running")
	base.PipelineDuration("completed", time.Second)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	seenNamed, seenUnnamed, seenRestart, seenState := false, false, false, false
	for _, scope := range data.ScopeMetrics {
		for _, current := range scope.Metrics {
			switch current.Name {
			case "eventsbridge.pipeline.duration":
				histogram := current.Data.(metricdata.Histogram[float64])
				for _, point := range histogram.DataPoints {
					name, present := point.Attributes.Value("pipeline.name")
					if present && name.AsString() == "orders" {
						seenNamed = true
					} else if !present {
						seenUnnamed = true
					}
				}
			case "eventsbridge.pipeline.restarts":
				for _, point := range current.Data.(metricdata.Sum[int64]).DataPoints {
					name, present := point.Attributes.Value("pipeline.name")
					seenRestart = seenRestart || present && name.AsString() == "orders" && point.Value == 1
				}
			case "eventsbridge.pipeline.state":
				for _, point := range current.Data.(metricdata.Sum[int64]).DataPoints {
					name, hasName := point.Attributes.Value("pipeline.name")
					state, hasState := point.Attributes.Value("state")
					seenState = seenState || hasName && hasState && name.AsString() == "orders" && state.AsString() == "running" && point.Value == 1
				}
			}
		}
	}
	require.True(t, seenNamed)
	require.True(t, seenUnnamed)
	require.True(t, seenRestart)
	require.True(t, seenState)
	require.NoError(t, provider.Shutdown(context.Background()))
}

func TestPipelineTracerAddsNameOnlyForNamedPipeline(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	base := provider.Tracer("test")
	_, named := pipelineTracer{Tracer: base, name: "orders"}.Start(context.Background(), "named")
	_, unnamed := pipelineTracer{Tracer: base}.Start(context.Background(), "unnamed")
	named.End()
	unnamed.End()
	spans := recorder.Ended()
	require.Len(t, spans, 2)
	require.Equal(t, attribute.String("pipeline.name", "orders"), spans[0].Attributes()[0])
	require.Empty(t, spans[1].Attributes())
}

func TestEventEmitAndBrokerStatsInManualReader(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	observer, err := newMetrics(provider, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute, time.Second, time.Second)
	require.NoError(t, err)
	named := observer.ForPipeline("producer")
	named.EventEmit("stored")
	named.EventEmit("failed")
	observer.RegisterBrokerStatsReader(func() BrokerStats {
		return BrokerStats{Queues: map[string]BrokerQueueStats{"consumer/events": {Pending: 2, Delayed: 1, Dead: 3}}, CommitErrors: 4, CheckpointFailures: 5}
	})
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	seenEmits, seenQueue, seenCommitErrors, seenCheckpointFailures := map[string]bool{}, false, false, false
	for _, scope := range data.ScopeMetrics {
		for _, current := range scope.Metrics {
			switch current.Name {
			case "eventsbridge.event.emits":
				for _, point := range current.Data.(metricdata.Sum[int64]).DataPoints {
					outcome, ok := point.Attributes.Value("outcome")
					pipeline, named := point.Attributes.Value("pipeline.name")
					if ok && named && pipeline.AsString() == "producer" && point.Value == 1 {
						seenEmits[outcome.AsString()] = true
					}
				}
			case "eventsbridge.broker.queue.pending":
				for _, point := range current.Data.(metricdata.Gauge[int64]).DataPoints {
					pipeline, p := point.Attributes.Value("pipeline")
					topic, q := point.Attributes.Value("topic")
					seenQueue = seenQueue || p && q && pipeline.AsString() == "consumer" && topic.AsString() == "events" && point.Value == 2
				}
			case "eventsbridge.broker.commit.errors":
				seenCommitErrors = current.Data.(metricdata.Sum[int64]).DataPoints[0].Value == 4
			case "eventsbridge.broker.checkpoint.failures":
				seenCheckpointFailures = current.Data.(metricdata.Sum[int64]).DataPoints[0].Value == 5
			}
		}
	}
	require.True(t, seenEmits["stored"] && seenEmits["failed"])
	require.True(t, seenQueue && seenCommitErrors && seenCheckpointFailures)
	require.NoError(t, provider.Shutdown(context.Background()))
}
func (blockingExporter) Shutdown(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestNewTracesDisabledDoesNotCreateProvider(t *testing.T) {
	set, err := NewTraces(TracesConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.Nil(t, set)
}

func TestNewTracesSupportsOTLPProtocolsAndSamplingRatio(t *testing.T) {
	for _, protocol := range []string{"http", "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			ratio := 0.25
			set, err := NewTraces(TracesConfig{Enabled: true, Protocol: protocol, SamplingRatio: &ratio, ShutdownTimeout: "1s"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			require.NoError(t, err)
			require.NotNil(t, set)
			require.NotNil(t, set.Tracer)
			require.NotNil(t, set.Propagator)
			require.Contains(t, set.sampling, "0.25")
			require.NoError(t, set.Shutdown())
		})
	}
}

func TestNewTracesDefaultsToFullRootSamplingAndFiveSecondShutdown(t *testing.T) {
	set, err := NewTraces(TracesConfig{Enabled: true}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.Contains(t, set.sampling, "AlwaysOn")
	started := time.Now()
	require.NoError(t, set.Shutdown())
	require.Less(t, time.Since(started), 5*time.Second)
}

func TestTraceProviderShutdownIsBoundedByConfiguredTimeout(t *testing.T) {
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(blockingExporter{}))
	_, span := provider.Tracer("timeout-test").Start(context.Background(), "pending")
	span.End()
	started := time.Now()
	err := shutdownTracerProvider(provider, slog.New(slog.NewTextHandler(io.Discard, nil)), 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("shutdown took %s, expected configured 20ms bound", elapsed)
	}
}

func TestNewTracesRejectsInvalidConfiguration(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, cfg := range []TracesConfig{
		{Enabled: true, Protocol: "udp"},
		{Enabled: true, Protocol: "http", Endpoint: "not a URL"},
		{Enabled: true, Protocol: "grpc", Endpoint: "https://collector:4317"},
		{Enabled: true, SamplingRatio: float64Pointer(1.1)},
		{Enabled: true, ShutdownTimeout: "0s"},
	} {
		_, err := NewTraces(cfg, logger)
		require.Error(t, err)
	}
}

func float64Pointer(value float64) *float64 { return &value }

func TestTrustAwareSamplerHonorsRemoteSampledFlagOnlyWhenTrusted(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("01000000000000000000000000000001")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("0100000000000001")
	require.NoError(t, err)
	remote := trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled, Remote: true})
	root := sdktrace.TraceIDRatioBased(0)
	sampler := trustAwareSampler{parent: sdktrace.ParentBased(root), root: root}
	parameters := sdktrace.SamplingParameters{
		ParentContext: trace.ContextWithRemoteSpanContext(context.Background(), remote),
		TraceID:       traceID,
		Name:          "pipeline",
		Kind:          trace.SpanKindInternal,
	}

	untrusted := sampler.ShouldSample(parameters)
	require.Equal(t, sdktrace.Drop, untrusted.Decision)

	parameters.ParentContext = WithTrustedRemoteContext(parameters.ParentContext, true)
	trusted := sampler.ShouldSample(parameters)
	require.Equal(t, sdktrace.RecordAndSample, trusted.Decision)
}

func TestTraceContextPropagatorIgnoresMalformedIncomingContext(t *testing.T) {
	ctx := (propagation.TraceContext{}).Extract(context.Background(), propagation.MapCarrier{
		"traceparent": "not-a-traceparent",
		"tracestate":  "bad state",
		"baggage":     "tenant=private",
	})
	if trace.SpanContextFromContext(ctx).IsValid() {
		t.Fatal("malformed remote context should not produce a valid parent")
	}
}

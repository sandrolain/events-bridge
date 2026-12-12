package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type blockingExporter struct{}

func (blockingExporter) ExportSpans(ctx context.Context, _ []sdktrace.ReadOnlySpan) error {
	<-ctx.Done()
	return ctx.Err()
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

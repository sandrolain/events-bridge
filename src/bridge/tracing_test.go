package bridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type traceTestRunner struct {
	process func(context.Context, *message.RunnerInput) error
}

func (r traceTestRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	return r.process(ctx, input)
}
func (traceTestRunner) Close() error { return nil }

type failingTraceExporter struct {
	err     error
	exports int
}

type sourceTraceCarrierMessage struct{ fields map[string]string }

func (m *sourceTraceCarrierMessage) GetID() []byte                           { return []byte("business-id") }
func (m *sourceTraceCarrierMessage) GetMetadata() (map[string]string, error) { return nil, nil }
func (m *sourceTraceCarrierMessage) GetData() ([]byte, error)                { return nil, nil }
func (*sourceTraceCarrierMessage) Ack(*message.ReplyData) error              { return nil }
func (*sourceTraceCarrierMessage) Nak() error                                { return nil }
func (m *sourceTraceCarrierMessage) W3CTraceContext() map[string]string      { return m.fields }

func (e *failingTraceExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error {
	e.exports++
	return e.err
}
func (*failingTraceExporter) Shutdown(context.Context) error { return nil }

func TestTraceExportFailureDoesNotChangeRunnerOutcome(t *testing.T) {
	exportErr := errors.New("collector unavailable")
	exporter := &failingTraceExporter{err: exportErr}
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = provider.Shutdown(ctx)
	}()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bridge := &EventsBridge{logger: logger, metrics: telemetry.NoopObserver(), tracer: provider.Tracer("bridge-test")}
	rootCtx, root := bridge.tracer.Start(context.Background(), "pipeline")
	msg := message.NewRunnerMessage(nil)
	msg.SetTraceContext(rootCtx)
	msg.SetTraceCompletion(func(string, error) { root.End() })
	runnerErr := errors.New("runner failure")
	called := 0
	err := bridge.callRunner(rootCtx, msg, 0, "test", traceTestRunner{process: func(ctx context.Context, _ *message.RunnerInput) error {
		called++
		if !trace.SpanFromContext(ctx).SpanContext().IsValid() {
			t.Fatal("runner context has no active trace span")
		}
		return runnerErr
	}})
	if !errors.Is(err, runnerErr) {
		t.Fatalf("expected runner error %v, got %v", runnerErr, err)
	}
	if called != 1 {
		t.Fatalf("expected one runner call, got %d", called)
	}
	msg.FinishTrace("failed", runnerErr)
	if exporter.exports < 2 {
		t.Fatalf("expected completed spans to reach the failing exporter, got %d exports", exporter.exports)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatalf("provider shutdown changed runner outcome: %v", err)
	}
}

func TestMalformedAndMissingSourceContextStartLocalTraceWithoutRejectingEvent(t *testing.T) {
	provider := sdktrace.NewTracerProvider()
	defer func() { _ = provider.Shutdown(context.Background()) }()
	bridge := &EventsBridge{
		cfg:             &config.Config{Source: connectors.SourceConfig{Type: "test"}},
		logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		metrics:         telemetry.NoopObserver(),
		tracer:          provider.Tracer("bridge-test"),
		tracePropagator: propagation.TraceContext{},
	}
	for _, fields := range []map[string]string{
		{},
		{"traceparent": "invalid", "tracestate": "bad state"},
	} {
		msg := message.NewRunnerMessage(&sourceTraceCarrierMessage{fields: fields})
		out := make(chan *message.RunnerMessage, 1)
		if !bridge.admitContextMessage(context.Background(), out, msg) {
			t.Fatal("event was rejected while processing missing or malformed trace context")
		}
		got := <-out
		spanContext := trace.SpanContextFromContext(got.TraceContext(context.Background()))
		if !spanContext.IsValid() || spanContext.IsRemote() {
			t.Fatalf("expected a valid local root span context, got %+v", spanContext)
		}
		got.FinishTrace("completed", nil)
	}
}

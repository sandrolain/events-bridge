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
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestAfterReplyTracing(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "failure"}[fail], func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			defer func() { _ = provider.Shutdown(context.Background()) }()
			var propagated trace.SpanContext
			runner := traceTestRunner{process: func(ctx context.Context, _ *message.RunnerInput) error {
				if ctx.Err() != nil {
					t.Fatalf("job context cancelled: %v", ctx.Err())
				}
				carrier := propagation.MapCarrier(message.W3CTraceHeaders(ctx))
				propagated = trace.SpanContextFromContext((propagation.TraceContext{}).Extract(context.Background(), carrier))
				if fail {
					return errors.New("failure")
				}
				return nil
			}}
			b := newAfterReplyBridge(runner)
			b.tracer = provider.Tracer("test")
			b.afterReplyQueue = make(chan *message.RunnerMessage, 1)
			sourceCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			pipelineCtx, pipeline := b.tracer.Start(sourceCtx, "pipeline")
			msg := message.NewRunnerMessage(newSignalMessage())
			msg.SetTraceContext(pipelineCtx)
			detached, err := message.NewDetachedRunnerMessage(msg)
			if err != nil {
				t.Fatal(err)
			}
			detached.SetTraceContext(trace.ContextWithSpanContext(context.Background(), trace.SpanContextFromContext(msg.TraceContext(context.Background()))))
			b.finishAfterReplyHandoff(msg, detached, true, settlementSucceeded, nil, nil)
			<-sourceCtx.Done()
			pipeline.End()
			b.runAfterReplyJob(context.Background(), <-b.afterReplyQueue)
			spans := recorder.Ended()
			var job, attempt sdktrace.ReadOnlySpan
			for _, span := range spans {
				if span.Name() == "after_reply" {
					job = span
				}
				if span.Name() == "runner.attempt" {
					attempt = span
				}
			}
			if job == nil || attempt == nil {
				t.Fatalf("missing spans: %v", spans)
			}
			if job.Parent().SpanID() != pipeline.SpanContext().SpanID() || attempt.Parent().SpanID() != job.SpanContext().SpanID() || propagated.SpanID() != attempt.SpanContext().SpanID() {
				t.Fatal("incorrect trace parentage or propagation")
			}
			want := "succeeded"
			status := codes.Unset
			if fail {
				want = "failed"
				status = codes.Error
			}
			if job.Status().Code != status {
				t.Fatalf("status: %v", job.Status())
			}
			found := false
			for _, attr := range job.Attributes() {
				if string(attr.Key) == "after_reply.outcome" && attr.Value.AsString() == want {
					found = true
				}
			}
			if !found {
				t.Fatalf("outcome attributes: %v", job.Attributes())
			}
		})
	}
}

func TestDroppedAfterReplyHasNoSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	b := newAfterReplyBridge(traceTestRunner{})
	b.tracer = provider.Tracer("test")
	b.enqueueAfterReply(message.NewRunnerMessage(newSignalMessage()))
	if len(recorder.Ended()) != 0 {
		t.Fatal("dropped job created a span")
	}
}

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
func (*sourceTraceCarrierMessage) Ack(*message.Reply) error                  { return nil }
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

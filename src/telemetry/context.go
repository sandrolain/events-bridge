package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type boundaryObserverContextKey struct{}

type pipelineTracer struct {
	trace.Tracer
	name string
}

func (t pipelineTracer) Start(ctx context.Context, spanName string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	if t.name != "" {
		options = append(options, trace.WithAttributes(attribute.String("pipeline.name", t.name)))
	}
	return t.Tracer.Start(ctx, spanName, options...)
}

// ForPipeline scopes telemetry instruments and spans to a named pipeline.
func ForPipelineTelemetry(observer Observer, tracer trace.Tracer, name string) (Observer, trace.Tracer) {
	if name == "" {
		return observer, tracer
	}
	if tracer != nil {
		tracer = pipelineTracer{Tracer: tracer, name: name}
	}
	return ForPipeline(observer, name), tracer
}

func WithBoundaryObserver(ctx context.Context, observer BoundaryObserver) context.Context {
	if observer == nil {
		return ctx
	}
	return context.WithValue(ctx, boundaryObserverContextKey{}, observer)
}

func RecordPublication(ctx context.Context, outcome string) {
	observer, ok := ctx.Value(boundaryObserverContextKey{}).(BoundaryObserver)
	if !ok || observer == nil {
		return
	}
	observer.Publication(outcome)
}

package tracetest

import (
	"context"
	"reflect"
	"testing"

	"github.com/sandrolain/events-bridge/src/message"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// AssertCarrierRoundTrip checks the W3C fields exposed by a source carrier,
// their OpenTelemetry round-trip, malformed-input handling, and baggage exclusion.
func AssertCarrierRoundTrip(t *testing.T, valid, malformed message.TraceContextProvider) {
	t.Helper()
	fields := valid.W3CTraceContext()
	if len(fields) != 2 || fields["traceparent"] == "" || fields["tracestate"] == "" {
		t.Fatalf("carrier must expose only traceparent and tracestate, got %#v", fields)
	}
	ctx := (propagation.TraceContext{}).Extract(context.Background(), propagation.MapCarrier(fields))
	if !trace.SpanContextFromContext(ctx).IsValid() {
		t.Fatalf("valid W3C carrier did not produce a valid span context: %#v", fields)
	}
	if got := message.W3CTraceHeaders(ctx); !reflect.DeepEqual(got, fields) {
		t.Fatalf("W3C carrier round-trip mismatch: got %#v, want %#v", got, fields)
	}
	if _, ok := message.W3CTraceHeaders(ctx)["baggage"]; ok {
		t.Fatal("W3C trace propagation included baggage")
	}

	badFields := malformed.W3CTraceContext()
	badCtx := (propagation.TraceContext{}).Extract(context.Background(), propagation.MapCarrier(badFields))
	if trace.SpanContextFromContext(badCtx).IsValid() {
		t.Fatalf("malformed W3C carrier produced a valid span context: %#v", badFields)
	}
}

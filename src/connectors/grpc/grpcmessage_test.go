package main

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors/grpc/proto"
	"github.com/sandrolain/events-bridge/src/internal/tracetest"
)

func TestGRPCMessageW3CTraceContext(t *testing.T) {
	msg := NewGRPCMessage(&proto.EventMessage{
		Traceparent: "00-11111111111111111111111111111111-2222222222222222-01",
		Tracestate:  "vendor=value",
	})
	got := msg.W3CTraceContext()
	if got["traceparent"] == "" || got["tracestate"] != "vendor=value" || len(got) != 2 {
		t.Fatalf("unexpected W3C context: %#v", got)
	}
	malformed := NewGRPCMessage(&proto.EventMessage{Traceparent: "malformed", Tracestate: "bad state"})
	tracetest.AssertCarrierRoundTrip(t, msg, malformed)
}

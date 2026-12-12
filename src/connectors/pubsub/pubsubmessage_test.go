package main

import (
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"github.com/sandrolain/events-bridge/src/internal/tracetest"
)

func TestPubSubMessageW3CTraceContext(t *testing.T) {
	msg := &PubSubMessage{msg: &pubsub.Message{Attributes: map[string]string{
		"traceparent": "00-11111111111111111111111111111111-2222222222222222-01",
		"tracestate":  "vendor=value",
		"baggage":     "tenant=private",
	}}}
	got := msg.W3CTraceContext()
	if got["traceparent"] == "" || got["tracestate"] != "vendor=value" || len(got) != 2 {
		t.Fatalf("unexpected W3C context: %#v", got)
	}
	malformed := &PubSubMessage{msg: &pubsub.Message{Attributes: map[string]string{
		"traceparent": "malformed", "tracestate": "bad state", "baggage": "tenant=private",
	}}}
	tracetest.AssertCarrierRoundTrip(t, msg, malformed)
}

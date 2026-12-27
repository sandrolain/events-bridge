package main

import (
	"bytes"
	"strings"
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

func TestPubSubMessageExposesDataMetadataAndSettlement(t *testing.T) {
	msg := &PubSubMessage{msg: &pubsub.Message{
		ID:   "provider-id",
		Data: []byte("payload"),
		Attributes: map[string]string{
			"region":      "eu",
			"traceparent": "00-11111111111111111111111111111111-2222222222222222-01",
		},
	}}
	if got := string(msg.GetID()); got != "provider-id" {
		t.Fatalf("GetID() = %q; want provider-id", got)
	}
	if got, err := msg.GetData(); err != nil || !bytes.Equal(got, []byte("payload")) {
		t.Fatalf("GetData() = %q, %v; want payload", got, err)
	}
	metadata, err := msg.GetMetadata()
	if err != nil || metadata["attributes"] == "" {
		t.Fatalf("GetMetadata() = %#v, %v; want serialized attributes", metadata, err)
	}
	if strings.Contains(metadata["attributes"], "traceparent") {
		t.Fatalf("trace metadata leaked into user attributes: %q", metadata["attributes"])
	}
	if err := msg.Ack(nil); err != nil {
		t.Fatalf("Ack() returned %v", err)
	}
	if err := msg.Nak(); err != nil {
		t.Fatalf("Nak() returned %v", err)
	}
}

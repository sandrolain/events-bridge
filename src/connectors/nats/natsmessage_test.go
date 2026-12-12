package main

import (
	"testing"

	nats "github.com/nats-io/nats.go"
	"github.com/sandrolain/events-bridge/src/internal/tracetest"
)

func TestNATSMessageBasics(t *testing.T) {
	h := nats.Header{}
	h.Set(NatsMessageIdHeader, "id-123")
	h.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	h.Set("tracestate", "vendor=value")
	orig := &nats.Msg{Subject: "test.subject", Data: []byte("hello"), Header: h}
	m := &NATSMessage{
		msg: orig,
		metadata: map[string]string{
			"subject": "test.subject",
		},
	}
	traceContext := m.W3CTraceContext()
	if traceContext["traceparent"] == "" || traceContext["tracestate"] != "vendor=value" {
		t.Fatalf("unexpected W3C context: %#v", traceContext)
	}
	badHeaders := nats.Header{}
	badHeaders.Set("traceparent", "malformed")
	badHeaders.Set("tracestate", "bad state")
	tracetest.AssertCarrierRoundTrip(t, m, &NATSMessage{msg: &nats.Msg{Header: badHeaders}})

	id := m.GetID()
	if string(id) != "id-123" {
		t.Fatalf("unexpected id: %q", string(id))
	}

	meta, err := m.GetMetadata()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta["subject"] != "test.subject" {
		t.Fatalf("unexpected subject metadata: %v", meta["subject"])
	}

	data, err := m.GetData()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(data) != "hello" {
		t.Fatalf("unexpected data: %s", string(data))
	}

	// Reply is no-op when Reply is empty
	if err := m.Ack(nil); err != nil {
		t.Fatalf("reply error: %v", err)
	}
}

package main

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/internal/tracetest"
)

func TestRedisStreamMessageKeepsTraceFieldsOutOfBusinessMetadata(t *testing.T) {
	msg := &RedisStreamMessage{msg: redis.XMessage{ID: "1-0", Values: map[string]interface{}{
		"data":        "payload",
		"traceparent": "00-11111111111111111111111111111111-2222222222222222-01",
		"tracestate":  "vendor=value",
		"name":        "event",
	}}}
	traceFields := msg.W3CTraceContext()
	if traceFields["traceparent"] == "" || traceFields["tracestate"] != "vendor=value" {
		t.Fatalf("unexpected W3C context: %#v", traceFields)
	}
	malformed := &RedisStreamMessage{msg: redis.XMessage{Values: map[string]interface{}{
		"traceparent": "malformed", "tracestate": "bad state", "baggage": "tenant=private",
	}}}
	tracetest.AssertCarrierRoundTrip(t, msg, malformed)
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := metadata["traceparent"]; ok {
		t.Fatal("traceparent leaked into business metadata")
	}
	if _, ok := metadata["tracestate"]; ok {
		t.Fatal("tracestate leaked into business metadata")
	}
}

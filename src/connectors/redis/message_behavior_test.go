package main

import (
	"errors"
	"fmt"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestRedisMessagesExposePayloadMetadataAndSettlement(t *testing.T) {
	channel := &RedisMessage{msg: &redis.Message{Channel: "events", Payload: "payload"}}
	if got := string(channel.GetID()); got != "events" {
		t.Fatalf("GetID() = %q; want events", got)
	}
	if got, err := channel.GetData(); err != nil || string(got) != "payload" {
		t.Fatalf("GetData() = %q, %v; want payload", got, err)
	}
	if got, err := channel.GetMetadata(); err != nil || got["channel"] != "events" {
		t.Fatalf("GetMetadata() = %#v, %v; want channel events", got, err)
	}
	if err := channel.Ack(nil); err != nil {
		t.Fatalf("Ack() returned %v", err)
	}
	if err := channel.Nak(); err != nil {
		t.Fatalf("Nak() returned %v", err)
	}
}

func TestRedisStreamMessageSettlementRetriesFailuresAndSettlesOnce(t *testing.T) {
	var calls []string
	failure := errors.New("ack unavailable")
	msg := &RedisStreamMessage{
		msg: redis.XMessage{ID: "1-0", Values: map[string]any{"data": "body"}},
		ack: func() error { calls = append(calls, "ack"); return failure },
		nak: func() error { calls = append(calls, "nak"); return nil },
	}
	if err := msg.Ack(nil); !errors.Is(err, failure) {
		t.Fatalf("first Ack() = %v; want %v", err, failure)
	}
	if err := msg.Nak(); err != nil {
		t.Fatalf("Nak() after failed Ack() = %v", err)
	}
	if err := msg.Ack(nil); err != nil {
		t.Fatalf("Ack() after successful Nak() = %v", err)
	}
	if got := fmt.Sprint(calls); got != "[ack nak]" {
		t.Fatalf("settlement calls = %s; want [ack nak]", got)
	}
	if err := msg.ReplyPreparationFailed(errors.New("reply unavailable")); err != nil {
		t.Fatalf("ReplyPreparationFailed() = %v", err)
	}
}

func TestRedisStreamMessageDataAndMetadataValidation(t *testing.T) {
	msg := &RedisStreamMessage{msg: redis.XMessage{ID: "7-1", Values: map[string]any{
		"payload": []byte("binary"), "traceparent": "00-11111111111111111111111111111111-2222222222222222-01", "count": int64(3),
	}}, dataKey: "payload"}
	if got, err := msg.GetData(); err != nil || string(got) != "binary" {
		t.Fatalf("GetData() = %q, %v; want binary", got, err)
	}
	metadata, err := msg.GetMetadata()
	if err != nil || metadata["id"] != "7-1" || metadata["count"] != "3" {
		t.Fatalf("GetMetadata() = %#v, %v; want id and count", metadata, err)
	}
	if _, found := metadata["traceparent"]; found {
		t.Fatalf("traceparent leaked into metadata: %#v", metadata)
	}
	if _, err := (&RedisStreamMessage{msg: redis.XMessage{Values: map[string]any{"data": 1}}}).GetData(); err == nil {
		t.Fatal("GetData() accepted a non-string data field")
	}
}

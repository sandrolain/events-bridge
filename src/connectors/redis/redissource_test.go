package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	errFmtNewSource      = "NewSource returned error: %v"
	errFmtCloseSource    = "failed to close source: %v"
	errFmtProduce        = "Produce returned error: %v"
	errFmtPublish        = "Publish returned error: %v"
	errFmtGetData        = "GetData returned error: %v"
	errFmtGetMetadata    = "GetMetadata returned error: %v"
	errFmtCloseStreamSrc = "failed to close stream source: %v"
	errFmtXAdd           = "XAdd returned error: %v"
	testDataString       = "data"
)

func TestSourceSettlementCapabilities(t *testing.T) {
	pubsub := (&RedisSource{}).SettlementCapabilities()
	stream := (&RedisStreamSource{}).SettlementCapabilities()
	if pubsub.Ack || pubsub.Nak || pubsub.Reply {
		t.Fatalf("Redis Pub/Sub capabilities = %+v, want no supported operations", pubsub)
	}
	if stream.Ack || stream.Nak || stream.Reply {
		t.Fatalf("Redis Streams capabilities = %+v, want no supported operations", stream)
	}
}

func TestRedisStreamDispatchDoesNotDuplicateInFlightEntry(t *testing.T) {
	source := &RedisStreamSource{ctx: context.Background(), c: make(chan *message.RunnerMessage, 2), inFlight: make(map[string]struct{}), slog: slog.New(slog.NewTextHandler(io.Discard, nil))}
	entry := redis.XMessage{ID: "1-0", Values: map[string]any{"data": "value"}}
	if err := source.dispatch(entry, "data"); err != nil {
		t.Fatal(err)
	}
	if err := source.dispatch(entry, "data"); err != nil {
		t.Fatal(err)
	}
	if got := len(source.c); got != 1 {
		t.Fatalf("queued %d messages, want 1", got)
	}
}

func TestRedisStreamSettlementCapabilities(t *testing.T) {
	cfg := &SourceConfig{Stream: "events", ConsumerGroup: "workers", ConsumerName: "worker-1"}
	if got := (&RedisStreamSource{config: cfg, useConsumerGrp: true}).SettlementCapabilities(); !got.Ack || got.Nak || got.Reply {
		t.Fatalf("consumer group capabilities = %+v, want Ack only", got)
	}
}

func TestRedisChannelSourceReceivesMessage(t *testing.T) {
	srv := newMiniredis(t)

	cfg := &SourceConfig{
		Address: srv.Addr(),
		Channel: "updates",
	}

	sourceAny, err := NewSource(cfg)
	if err != nil {
		t.Fatalf(errFmtNewSource, err)
	}
	source, ok := sourceAny.(*RedisSource)
	if !ok {
		t.Fatal("failed to cast source to RedisSource")
	}
	t.Cleanup(func() {
		if err := source.Close(); err != nil {
			t.Fatalf(errFmtCloseSource, err)
		}
	})

	messages, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(errFmtProduce, err)
	}

	// Ensure subscription is ready before publishing the message.
	time.Sleep(10 * time.Millisecond)

	client := newRedisClient(t, srv.Addr())
	if err := client.Publish(context.Background(), "updates", "hello").Err(); err != nil {
		t.Fatalf(errFmtPublish, err)
	}

	select {
	case msg := <-messages:
		data, err := msg.GetData()
		if err != nil {
			t.Fatalf(errFmtGetData, err)
		}
		if string(data) != "hello" {
			t.Fatalf("expected data 'hello', got %q", string(data))
		}

		metadata, err := msg.GetMetadata()
		if err != nil {
			t.Fatalf(errFmtGetMetadata, err)
		}
		if channel := metadata["channel"]; channel != "updates" {
			t.Fatalf("expected metadata channel 'updates', got %q", channel)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func TestRedisStreamSourceReceivesMessage(t *testing.T) {
	srv := newMiniredis(t)

	cfg := &SourceConfig{
		Address:       srv.Addr(),
		Stream:        "events",
		StreamDataKey: "payload",
		LastID:        "0",
	}

	sourceAny, err := NewSource(cfg)
	if err != nil {
		t.Fatalf(errFmtNewSource, err)
	}
	streamSource, ok := sourceAny.(*RedisStreamSource)
	if !ok {
		t.Fatal("failed to cast source to RedisStreamSource")
	}
	t.Cleanup(func() {
		if err := streamSource.Close(); err != nil {
			t.Fatalf(errFmtCloseStreamSrc, err)
		}
	})

	messages, err := streamSource.Produce(context.Background(), 2)
	if err != nil {
		t.Fatalf(errFmtProduce, err)
	}

	client := newRedisClient(t, srv.Addr())
	if err := client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "events",
		Values: map[string]any{"payload": testDataString},
	}).Err(); err != nil {
		t.Fatalf(errFmtXAdd, err)
	}

	select {
	case msg := <-messages:
		data, err := msg.GetData()
		if err != nil {
			t.Fatalf(errFmtGetData, err)
		}
		if string(data) != testDataString {
			t.Fatalf("expected payload 'data', got %q", string(data))
		}

		metadata, err := msg.GetMetadata()
		if err != nil {
			t.Fatalf(errFmtGetMetadata, err)
		}
		if metadata["payload"] != testDataString {
			t.Fatalf("expected metadata payload 'data', got %q", metadata["payload"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for stream message")
	}
}

func TestRedisStreamSettlementCapabilitiesFromConfig(t *testing.T) {
	grouped, err := NewStreamSource(&SourceConfig{Stream: "events", ConsumerGroup: "workers", ConsumerName: "bridge-1"})
	if err != nil {
		t.Fatal(err)
	}
	if got := grouped.(connectors.SettlementCapabilitiesProvider).SettlementCapabilities(); got != (connectors.SettlementCapabilities{Ack: true}) {
		t.Fatalf("consumer group SettlementCapabilities() = %+v, want Ack only", got)
	}

	plain, err := NewStreamSource(&SourceConfig{Stream: "events"})
	if err != nil {
		t.Fatal(err)
	}
	if got := plain.(connectors.SettlementCapabilitiesProvider).SettlementCapabilities(); got != (connectors.SettlementCapabilities{}) {
		t.Fatalf("plain XREAD SettlementCapabilities() = %+v, want none", got)
	}
}

func TestRedisChannelSourceSettlementCapabilitiesFromConfig(t *testing.T) {
	source, err := NewChannelSource(&SourceConfig{Channel: "events"})
	if err != nil {
		t.Fatal(err)
	}
	if got := source.(connectors.SettlementCapabilitiesProvider).SettlementCapabilities(); got != (connectors.SettlementCapabilities{}) {
		t.Fatalf("Pub/Sub SettlementCapabilities() = %+v, want none", got)
	}
}

func TestRedisSourceConfigSettlementCapabilities(t *testing.T) {
	for _, cfg := range []*SourceConfig{
		{Channel: "events"},
		{Stream: "events", ConsumerGroup: "workers", ConsumerName: "worker-1"},
	} {
		if got, want := (&RedisSource{cfg: cfg}).SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
			t.Fatalf("source capabilities = %+v, config = %+v", got, want)
		}
		stream := &RedisStreamSource{config: cfg, useConsumerGrp: cfg.ConsumerGroup != "" && cfg.ConsumerName != ""}
		if got, want := stream.SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
			t.Fatalf("stream source capabilities = %+v, config = %+v", got, want)
		}
	}
}

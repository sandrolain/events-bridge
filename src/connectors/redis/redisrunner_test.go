package main

import (
	"context"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

const (
	errFmtNewRunner    = "NewRunner returned error: %v"
	errFmtCloseRunner  = "failed to close target: %v"
	errFmtConsume      = "Consume returned error: %v"
	errFmtXRangeFailed = "XRange failed: %v"
)

func newStubRunnerMessage(data string, metadata map[string]string) *message.RunnerMessage {
	stub := testutil.NewAdapter([]byte(data), metadata)
	msg := message.NewRunnerMessage(stub)
	if metadata != nil {
		msg.SetMetadata(metadata)
	}
	msg.SetData([]byte(data))
	return msg
}

func newMiniredis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	srv, err := miniredis.Run()
	if err != nil {
		t.Fatalf("failed to start miniredis: %v", err)
	}
	t.Cleanup(func() {
		srv.Close()
	})
	return srv
}

func newRedisClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Fatalf("failed to close redis client: %v", err)
		}
	})
	return client
}

func TestRedisServiceGet(t *testing.T) {
	srv := newMiniredis(t)
	srv.Set("present", "value")
	service, err := NewService(&ServiceConfig{Address: srv.Addr(), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	reader := service.(connectors.KeyValueReader)

	value, found, err := reader.Get(context.Background(), "present")
	if err != nil || !found || string(value) != "value" {
		t.Fatalf("Get(present) = %q, %t, %v", value, found, err)
	}
	value, found, err = reader.Get(context.Background(), "missing")
	if err != nil || found || value != nil {
		t.Fatalf("Get(missing) = %q, %t, %v", value, found, err)
	}
}

func TestRedisServiceGetReturnsProviderAndCancellationErrors(t *testing.T) {
	srv := newMiniredis(t)
	service, err := NewService(&ServiceConfig{Address: srv.Addr(), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	reader := service.(connectors.KeyValueReader)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := reader.Get(ctx, "key"); err == nil {
		t.Fatal("Get with canceled context returned no error")
	}

	srv.Close()
	if _, _, err := reader.Get(context.Background(), "key"); err == nil {
		t.Fatal("Get with unavailable Redis returned no error")
	}
}

func TestRedisServiceSetAndDelete(t *testing.T) {
	srv := newMiniredis(t)
	service, err := NewService(&ServiceConfig{Address: srv.Addr(), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	writer := service.(connectors.KeyValueWriter)
	reader := service.(connectors.KeyValueReader)

	if err := writer.Set(context.Background(), "no-expiry", []byte("plain"), 0); err != nil {
		t.Fatalf("Set without TTL returned error: %v", err)
	}
	if ttl := srv.TTL("no-expiry"); ttl != 0 {
		t.Fatalf("Set without TTL has TTL %v, want no expiry", ttl)
	}
	value, found, err := reader.Get(context.Background(), "no-expiry")
	if err != nil || !found || string(value) != "plain" {
		t.Fatalf("Get(no-expiry) = %q, %t, %v", value, found, err)
	}

	if err := writer.Set(context.Background(), "expires", []byte("temporary"), time.Minute); err != nil {
		t.Fatalf("Set with TTL returned error: %v", err)
	}
	if ttl := srv.TTL("expires"); ttl != time.Minute {
		t.Fatalf("Set with TTL has TTL %v, want %v", ttl, time.Minute)
	}

	if err := writer.Delete(context.Background(), "no-expiry"); err != nil {
		t.Fatalf("Delete(existing) returned error: %v", err)
	}
	if err := writer.Delete(context.Background(), "missing"); err != nil {
		t.Fatalf("Delete(missing) returned error: %v", err)
	}
}

func TestRedisServiceSetAndDeleteReturnProviderAndCancellationErrors(t *testing.T) {
	srv := newMiniredis(t)
	service, err := NewService(&ServiceConfig{Address: srv.Addr(), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	writer := service.(connectors.KeyValueWriter)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := writer.Set(ctx, "key", []byte("value"), 0); err == nil {
		t.Fatal("Set with canceled context returned no error")
	}
	if err := writer.Delete(ctx, "key"); err == nil {
		t.Fatal("Delete with canceled context returned no error")
	}

	srv.Close()
	if err := writer.Set(context.Background(), "key", []byte("value"), 0); err == nil {
		t.Fatal("Set with unavailable Redis returned no error")
	}
	if err := writer.Delete(context.Background(), "key"); err == nil {
		t.Fatal("Delete with unavailable Redis returned no error")
	}
}

func TestRedisServiceRejectsInvalidTLSConfig(t *testing.T) {
	_, err := NewService(&ServiceConfig{
		Address: "localhost:6379",
		TLS:     &tlsconfig.Config{Enabled: true, CertFile: "missing-client-cert.pem"},
	})
	if err == nil {
		t.Fatal("NewService with invalid TLS config returned no error")
	}
}

func TestRedisStreamRunnerConsumeStoresMessage(t *testing.T) {
	srv := newMiniredis(t)
	cfg := &RunnerConfig{
		Address: srv.Addr(),
		Stream:  "events",
	}

	targetAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errFmtNewRunner, err)
	}

	target, ok := targetAny.(*RedisStreamRunner)
	if !ok {
		t.Fatalf("expected RedisStreamRunner, got %T", targetAny)
	}
	t.Cleanup(func() {
		if err := target.Close(); err != nil {
			t.Fatalf(errFmtCloseRunner, err)
		}
	})

	msg := newStubRunnerMessage("hello", nil)

	if err := target.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf(errFmtConsume, err)
	}

	client := newRedisClient(t, srv.Addr())
	res, err := client.XRange(context.Background(), "events", "-", "+").Result()
	if err != nil {
		t.Fatalf(errFmtXRangeFailed, err)
	}

	if len(res) != 1 {
		t.Fatalf("expected 1 message, got %d", len(res))
	}

	if got := res[0].Values["data"]; got != "hello" {
		t.Fatalf("expected data to be 'hello', got %v", got)
	}
}

func TestRedisStreamRunnerDoesNotPublishAfterContextCancellation(t *testing.T) {
	srv := newMiniredis(t)
	runner, err := NewRunner(&RunnerConfig{Address: srv.Addr(), Stream: "canceled-events"})
	if err != nil {
		t.Fatal(err)
	}
	streamRunner := runner.(*RedisStreamRunner)
	t.Cleanup(func() { _ = streamRunner.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runner.Process(ctx, message.NewRunnerInput(newStubRunnerMessage("payload", nil))); err == nil {
		t.Fatal("Process() with canceled context succeeded")
	}
	client := newRedisClient(t, srv.Addr())
	entries, err := client.XRange(context.Background(), "canceled-events", "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("canceled Process() wrote %d stream entries; want none", len(entries))
	}
}

func TestRedisStreamRunnerMetadataOverride(t *testing.T) {
	srv := newMiniredis(t)
	cfg := &RunnerConfig{
		Address:               srv.Addr(),
		Stream:                "default-stream",
		StreamFromMetadataKey: "stream",
	}

	targetAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errFmtNewRunner, err)
	}
	target, ok := targetAny.(*RedisStreamRunner)
	if !ok {
		t.Fatal("failed to cast target to RedisStreamRunner")
	}
	t.Cleanup(func() {
		if err := target.Close(); err != nil {
			t.Fatalf(errFmtCloseRunner, err)
		}
	})

	msg := newStubRunnerMessage("hello", map[string]string{"stream": "custom-stream"})

	if err := target.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf(errFmtConsume, err)
	}

	client := newRedisClient(t, srv.Addr())

	custom, err := client.XRange(context.Background(), "custom-stream", "-", "+").Result()
	if err != nil {
		t.Fatalf("XRange custom failed: %v", err)
	}
	if len(custom) != 1 {
		t.Fatalf("expected 1 message in custom-stream, got %d", len(custom))
	}

	defaultRes, err := client.XRange(context.Background(), "default-stream", "-", "+").Result()
	if err != nil && err != redis.Nil {
		t.Fatalf("unexpected error reading default-stream: %v", err)
	}
	if len(defaultRes) != 0 {
		t.Fatalf("expected empty default-stream, got %d entries", len(defaultRes))
	}
}

func TestRedisStreamRunnerCustomDataKey(t *testing.T) {
	srv := newMiniredis(t)
	cfg := &RunnerConfig{
		Address:       srv.Addr(),
		Stream:        "events",
		StreamDataKey: "payload",
	}

	targetAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errFmtNewRunner, err)
	}
	target, ok := targetAny.(*RedisStreamRunner)
	if !ok {
		t.Fatal("failed to cast target to RedisStreamRunner")
	}
	t.Cleanup(func() {
		if err := target.Close(); err != nil {
			t.Fatalf(errFmtCloseRunner, err)
		}
	})

	msg := newStubRunnerMessage("payload-data", nil)

	if err := target.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf(errFmtConsume, err)
	}

	client := newRedisClient(t, srv.Addr())
	res, err := client.XRange(context.Background(), "events", "-", "+").Result()
	if err != nil {
		t.Fatalf(errFmtXRangeFailed, err)
	}

	if val, ok := res[0].Values["payload"]; !ok || val != "payload-data" {
		t.Fatalf("expected payload 'payload-data', got %v", res[0].Values)
	}
}

func TestRedisStreamRunnerClose(t *testing.T) {
	srv := newMiniredis(t)
	cfg := &RunnerConfig{
		Address: srv.Addr(),
		Stream:  "events",
	}

	targetAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errFmtNewRunner, err)
	}
	target, ok := targetAny.(*RedisStreamRunner)
	if !ok {
		t.Fatal("failed to cast target to RedisStreamRunner")
	}

	if err := target.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	if err := target.client.Ping(context.Background()).Err(); err == nil {
		t.Fatalf("expected ping after close to fail")
	}
}

func TestRedisChannelTargetPublishesMessage(t *testing.T) {
	srv := newMiniredis(t)
	cfg := &RunnerConfig{
		Address: "",
		Channel: "notifications",
	}
	cfg.Address = srv.Addr()

	targetAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errFmtNewRunner, err)
	}
	target, ok := targetAny.(*RedisRunner)
	if !ok {
		t.Fatal("failed to cast target to RedisRunner")
	}
	t.Cleanup(func() {
		if err := target.Close(); err != nil {
			t.Fatalf(errFmtCloseRunner, err)
		}
	})

	client := newRedisClient(t, srv.Addr())
	pubsub := client.Subscribe(context.Background(), "notifications")
	defer func() {
		if err := pubsub.Close(); err != nil {
			t.Logf("failed to close pubsub: %v", err)
		}
	}()

	// Wait for subscription to be ready
	time.Sleep(50 * time.Millisecond)

	msg := newStubRunnerMessage("notify", nil)

	if err := target.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf(errFmtConsume, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	received, err := pubsub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("ReceiveMessage failed: %v", err)
	}

	if received.Payload != "notify" {
		t.Fatalf("expected payload 'notify', got %q", received.Payload)
	}
}

func TestRedisChannelTargetMetadataOverride(t *testing.T) {
	srv := newMiniredis(t)
	cfg := &RunnerConfig{
		Address:                srv.Addr(),
		Channel:                "default",
		ChannelFromMetadataKey: "channel",
	}

	targetAny, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(errFmtNewRunner, err)
	}
	target, ok := targetAny.(*RedisRunner)
	if !ok {
		t.Fatal("failed to cast target to RedisRunner")
	}
	t.Cleanup(func() {
		if err := target.Close(); err != nil {
			t.Fatalf(errFmtCloseRunner, err)
		}
	})

	client := newRedisClient(t, srv.Addr())
	pubsub := client.Subscribe(context.Background(), "custom")
	defer func() {
		if err := pubsub.Close(); err != nil {
			t.Logf("failed to close pubsub: %v", err)
		}
	}()

	// Wait for subscription to be ready
	time.Sleep(50 * time.Millisecond)

	msg := newStubRunnerMessage("notify", map[string]string{"channel": "custom"})

	if err := target.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf(errFmtConsume, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	received, err := pubsub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("ReceiveMessage failed: %v", err)
	}

	if received.Payload != "notify" {
		t.Fatalf("expected payload 'notify', got %q", received.Payload)
	}
}

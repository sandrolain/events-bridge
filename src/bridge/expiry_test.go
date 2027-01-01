package bridge

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func TestEmitTTLMetadataUsesAvailabilityTime(t *testing.T) {
	for _, delay := range []time.Duration{0, time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			b := openEmitBroker(t, 2)
			consumer, err := b.Consumer("consumer", "events")
			require.NoError(t, err)
			defer consumer.Close()
			runner := &emitRunner{bridge: newEmitBridge(b, "http"), options: &config.EmitOptions{Topic: "events", Delay: delay, TTL: 3 * time.Second}}
			started := time.Now()
			require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"eb.event.expires": "spoof"})))))
			delivery, err := consumer.Receive(context.Background())
			require.NoError(t, err)
			envelope, err := decodeEventEnvelope(delivery.Body)
			require.NoError(t, err)
			expires, err := time.Parse(time.RFC3339Nano, envelope.Metadata["eb.event.expires"])
			require.NoError(t, err)
			want := started.Add(delay + 3*time.Second)
			require.WithinDuration(t, want, expires, 20*time.Millisecond)
		})
	}
}

func TestEmitWithoutTTLOmitsExpiry(t *testing.T) {
	b := openEmitBroker(t, 1)
	consumer, err := b.Consumer("consumer", "events")
	require.NoError(t, err)
	defer consumer.Close()
	runner := &emitRunner{bridge: newEmitBridge(b, "http"), options: &config.EmitOptions{Topic: "events"}}
	require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter(nil, nil)))))
	delivery, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	envelope, err := decodeEventEnvelope(delivery.Body)
	require.NoError(t, err)
	require.NotContains(t, envelope.Metadata, "eb.event.expires")
}

func TestInternalMessageExpiryIgnoresInvalidAndExternalMetadata(t *testing.T) {
	for _, value := range []string{"", "invalid"} {
		internal := &internalMessage{eventEnvelope: eventEnvelope{Metadata: map[string]string{"eb.event.expires": value}}}
		_, ok := internal.expiry()
		require.False(t, ok)
	}
	client := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"eb.event.expires": time.Now().Add(-time.Hour).Format(time.RFC3339Nano)}))
	_, ok := messageExpiry(client)
	require.False(t, ok)
}

func TestExpiredMessageSettlesBeforeFirstRunner(t *testing.T) {
	b := openEmitBroker(t, 1)
	consumer, err := b.Consumer("consumer", "events")
	require.NoError(t, err)
	defer consumer.Close()
	body, err := encodeEventEnvelope(eventEnvelope{Metadata: map[string]string{"eb.event.id": "expired", "eb.event.expires": time.Now().Add(-time.Second).Format(time.RFC3339Nano)}})
	require.NoError(t, err)
	require.NoError(t, b.PublishAt(context.Background(), "events", body, time.Second, time.Time{}))
	delivery, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	msg := message.NewRunnerMessage(&internalMessage{eventEnvelope: eventEnvelope{Metadata: map[string]string{"eb.event.id": "expired", "eb.event.expires": time.Now().Add(-time.Second).Format(time.RFC3339Nano)}}, delivery: delivery, stopping: make(chan struct{})})
	calls, failures := 0, 0
	runner := retryRunnerFunc(func(context.Context, *message.RunnerInput) error { calls++; return nil })
	failureRunner := retryRunnerFunc(func(context.Context, *message.RunnerInput) error { failures++; return nil })
	bridge := &EventsBridge{logger: newTestLogger(), onFailureRunners: []RunnerItem{{Runner: failureRunner, Config: connectors.RunnerConfig{Type: "failure"}}}}
	_, keep, runErr := bridge.processRunnerMessageMode(context.Background(), msg, 0, runner, connectors.RunnerConfig{Type: "test"}, nil, nil, true)
	require.NoError(t, runErr)
	require.False(t, keep)
	require.Zero(t, calls)
	require.Zero(t, failures)
	stats := b.Stats().Queues["consumer/events"]
	require.Zero(t, stats.Pending)
}

func TestExpiredMessageSkipsRetryWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lastErr := errors.New("temporary")
		calls := 0
		expires := time.Now().Add(time.Second)
		msg := message.NewRunnerMessage(&internalMessage{eventEnvelope: eventEnvelope{Metadata: map[string]string{"eb.event.expires": expires.Format(time.RFC3339Nano)}}})
		bridge := &EventsBridge{logger: newTestLogger()}
		started := time.Now()
		err := bridge.callRunnerWithRetry(context.Background(), msg, 0, "test", retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			return fixedWait(lastErr, 2*time.Second)
		}), connectors.RunnerRetryConfig{MaxDelay: 2 * time.Second, MaxElapsed: time.Minute})
		require.ErrorIs(t, err, lastErr)
		require.Equal(t, 1, calls)
		require.Zero(t, time.Since(started))
	})
}

func TestUnexpiredMessageRunsFirstRunner(t *testing.T) {
	calls := 0
	msg := message.NewRunnerMessage(&internalMessage{eventEnvelope: eventEnvelope{Metadata: map[string]string{"eb.event.expires": time.Now().Add(time.Minute).Format(time.RFC3339Nano)}}})
	runner := retryRunnerFunc(func(context.Context, *message.RunnerInput) error { calls++; return nil })
	bridge := &EventsBridge{logger: newTestLogger()}
	_, keep, err := bridge.processRunnerMessageMode(context.Background(), msg, 0, runner, connectors.RunnerConfig{Type: "test"}, nil, nil, true)
	require.NoError(t, err)
	require.True(t, keep)
	require.Equal(t, 1, calls)
}

func TestExpiredMessageBehindDelaySettlesWithoutRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := openEmitBroker(t, 1)
		consumer, err := b.Consumer("consumer", "events")
		require.NoError(t, err)
		defer consumer.Close()
		expires := time.Now().Add(time.Second)
		body, err := encodeEventEnvelope(eventEnvelope{Metadata: map[string]string{"eb.event.expires": expires.Format(time.RFC3339Nano)}})
		require.NoError(t, err)
		require.NoError(t, b.PublishAt(context.Background(), "events", body, time.Second, time.Now().Add(2*time.Second)))
		time.Sleep(2 * time.Second)
		delivery, err := consumer.Receive(context.Background())
		require.NoError(t, err)
		msg := message.NewRunnerMessage(&internalMessage{eventEnvelope: eventEnvelope{Metadata: map[string]string{"eb.event.expires": expires.Format(time.RFC3339Nano)}}, delivery: delivery, stopping: make(chan struct{})})
		calls := 0
		runner := retryRunnerFunc(func(context.Context, *message.RunnerInput) error { calls++; return nil })
		bridge := &EventsBridge{logger: newTestLogger()}
		_, _, err = bridge.processRunnerMessageMode(context.Background(), msg, 0, runner, connectors.RunnerConfig{Type: "test"}, nil, nil, true)
		require.NoError(t, err)
		require.Zero(t, calls)
	})
}

// A failure is often handled after the expiry, so its destinations must keep their retries.
func TestFailureRecordHasNoExpiry(t *testing.T) {
	msg := message.NewRunnerMessage(&internalMessage{eventEnvelope: eventEnvelope{Metadata: map[string]string{"eb.event.expires": time.Now().Add(-time.Second).Format(time.RFC3339Nano)}}})
	_, ok := messageExpiry(msg)
	require.True(t, ok)
	record, err := message.NewFailureRecord(msg, nil)
	require.NoError(t, err)
	_, ok = messageExpiry(record)
	require.False(t, ok)
}

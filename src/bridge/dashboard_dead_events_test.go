package bridge

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/stretchr/testify/require"
)

func TestBrokerDeadEventStoreDecodesMetadataAndKeepsUnreadableEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, err := broker.Open(ctx, broker.Options{Path: filepath.Join(t.TempDir(), "events.db"), MaxPending: 10, Subscriptions: []broker.Subscription{{Pipeline: "consumer", Topic: "events", MaxDeliveries: 1}}})
	require.NoError(t, err)
	defer b.Close()
	body, err := encodeEventEnvelope(eventEnvelope{Metadata: map[string]string{"kind": "test"}, Data: []byte("hidden payload")})
	require.NoError(t, err)
	require.NoError(t, b.Publish(ctx, "events", body, 0))
	require.NoError(t, b.Publish(ctx, "events", []byte("not an envelope"), 0))
	consumer, err := b.Consumer("consumer", "events")
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		delivery, err := consumer.Receive(ctx)
		require.NoError(t, err)
		dead, err := delivery.Nak(ctx)
		require.NoError(t, err)
		require.True(t, dead)
	}
	store := &brokerDeadEventStore{broker: b, subscriptions: []broker.Subscription{{Pipeline: "consumer", Topic: "events"}}, logger: slog.New(slog.NewTextHandler(discardWriter{}, nil))}
	require.Equal(t, []dashboard.DeadQueue{{Pipeline: "consumer", Topic: "events", Dead: 2}}, store.DeadQueues())
	events, err := store.DeadEvents("consumer", "events", 50, 0)
	require.NoError(t, err)
	require.Len(t, events, 2)
	for _, event := range events {
		require.Greater(t, event.Size, 0)
		if event.Size == len(body) {
			require.Equal(t, map[string]string{"kind": "test"}, event.Metadata)
		} else {
			require.Empty(t, event.Metadata)
		}
	}
	require.NoError(t, store.DeleteDead("consumer", "events", events[0].ID))
	require.NoError(t, store.RequeueDead("consumer", "events", events[1].ID))
}

func TestBrokerDeadEventStoreRequeueClearsExpiry(t *testing.T) {
	ctx := context.Background()
	b, err := broker.Open(ctx, broker.Options{Path: filepath.Join(t.TempDir(), "events.db"), MaxPending: 2, Subscriptions: []broker.Subscription{{Pipeline: "consumer", Topic: "events", MaxDeliveries: 1}}})
	require.NoError(t, err)
	defer b.Close()
	body, err := encodeEventEnvelope(eventEnvelope{Metadata: map[string]string{"eb.event.expires": time.Now().Add(-time.Minute).Format(time.RFC3339Nano), "eb.event.id": "requeued"}})
	require.NoError(t, err)
	require.NoError(t, b.Publish(ctx, "events", body, 0))
	consumer, err := b.Consumer("consumer", "events")
	require.NoError(t, err)
	dead, err := consumer.Receive(ctx)
	require.NoError(t, err)
	isDead, err := dead.Nak(ctx)
	require.NoError(t, err)
	require.True(t, isDead)
	store := &brokerDeadEventStore{broker: b, logger: slog.New(slog.NewTextHandler(discardWriter{}, nil))}
	require.NoError(t, store.RequeueDead("consumer", "events", string(dead.ID)))
	requeued, err := consumer.Receive(ctx)
	require.NoError(t, err)
	envelope, err := decodeEventEnvelope(requeued.Body)
	require.NoError(t, err)
	require.NotContains(t, envelope.Metadata, "eb.event.expires")
	require.Equal(t, "requeued", envelope.Metadata["eb.event.id"])
}

type discardWriter struct{}

func (discardWriter) Write(data []byte) (int, error) { return len(data), nil }

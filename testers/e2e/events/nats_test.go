//go:build e2e

package eventse2e

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/stretchr/testify/require"
)

func startNATS(t *testing.T, jetStream bool) (*server.Server, *nats.Conn) {
	t.Helper()
	broker, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: jetStream, StoreDir: t.TempDir(),
	})
	require.NoError(t, err)
	go broker.Start()
	t.Cleanup(func() {
		broker.Shutdown()
		broker.WaitForShutdown()
	})
	require.True(t, broker.ReadyForConnections(eventTimeout), "NATS did not start")
	client, err := nats.Connect(broker.ClientURL(), nats.Timeout(eventTimeout), nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return broker, client
}

func testNATSCorePipeline(t *testing.T, binary string) {
	broker, client := startNATS(t, false)
	const subject = "events.requests"
	requests := make(chan capturedRequest, 8)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := captureRequest(r)
		if err != nil {
			http.Error(w, "read fixture request", http.StatusBadRequest)
			return
		}
		select {
		case requests <- req:
		default:
			http.Error(w, "fixture capture queue full", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write(req.body)
	}))
	t.Cleanup(receiver.Close)
	cfg := config.Config{
		Source: connectors.SourceConfig{Type: "nats", Reply: true, Options: map[string]any{
			"address": broker.ClientURL(), "subject": subject, "mode": "request",
		}},
		Runners: []connectors.RunnerConfig{
			transform(`{"value": $uppercase(value)}`),
			publishHTTP(receiver.URL),
		},
	}
	startBridge(t, binary, cfg)
	waitNATSSubscription(t, broker, subject)

	t.Run("success-replies-with-final-payload", func(t *testing.T) {
		reply := natsRequest(t, client, subject, `{"value":"request"}`)
		require.JSONEq(t, `{"value":"REQUEST"}`, string(reply.Data))
		require.Equal(t, reply.Data, takeRequest(t, requests).body)
		requireNoRequest(t, requests)
	})

	t.Run("runner-failure-replies-with-generic-error", func(t *testing.T) {
		reply := natsRequest(t, client, subject, `{"value":`)
		require.Equal(t, `{"error":"request processing failed"}`, string(reply.Data))
		requireNoRequest(t, requests)
	})

	t.Run("one-way-event-reaches-destination", func(t *testing.T) {
		require.NoError(t, client.Publish(subject, []byte(`{"value":"one-way"}`)))
		require.NoError(t, client.FlushTimeout(eventTimeout))
		require.JSONEq(t, `{"value":"ONE-WAY"}`, string(takeRequest(t, requests).body))
		requireNoRequest(t, requests)
	})

	t.Run("reply-disabled-still-processes-event", func(t *testing.T) {
		const noReplySubject = "events.no-reply"
		cfg.Source.Reply = false
		cfg.Source.Options["subject"] = noReplySubject
		startBridge(t, binary, cfg)
		waitNATSSubscription(t, broker, noReplySubject)
		inbox := nats.NewInbox()
		replies, err := client.SubscribeSync(inbox)
		require.NoError(t, err)
		t.Cleanup(func() { _ = replies.Unsubscribe() })
		require.NoError(t, client.FlushTimeout(eventTimeout))
		require.NoError(t, client.PublishRequest(noReplySubject, inbox, []byte(`{"value":"silent"}`)))
		require.JSONEq(t, `{"value":"SILENT"}`, string(takeRequest(t, requests).body))
		_, err = replies.NextMsg(750 * time.Millisecond)
		require.ErrorIs(t, err, nats.ErrTimeout)
		requireNoRequest(t, requests)
	})
}

func waitNATSSubscription(t *testing.T, broker *server.Server, subject string) {
	t.Helper()
	require.Eventually(t, func() bool {
		stats, err := broker.Subsz(&server.SubszOptions{Test: subject, Subscriptions: true})
		return err == nil && len(stats.Subs) == 1
	}, eventTimeout, 30*time.Millisecond, "bridge did not subscribe to %s", subject)
}

func natsRequest(t *testing.T, client *nats.Conn, subject, data string) *nats.Msg {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), eventTimeout)
	defer cancel()
	reply, err := client.RequestWithContext(ctx, subject, []byte(data))
	require.NoError(t, err)
	return reply
}

func testJetStreamPipeline(t *testing.T, binary string) {
	t.Run("acks-after-destination-success", func(t *testing.T) {
		testJetStreamDelivery(t, binary, false)
	})
	t.Run("redelivers-after-destination-error", func(t *testing.T) {
		testJetStreamDelivery(t, binary, true)
	})
}

func testJetStreamDelivery(t *testing.T, binary string, rejectFirst bool) {
	const stream, consumer, subject = "EVENTS", "delivery", "events.delivery"
	broker, client := startNATS(t, true)
	js, err := client.JetStream(nats.MaxWait(2 * time.Second))
	require.NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	_, err = js.AddConsumer(stream, &nats.ConsumerConfig{
		Durable: consumer, FilterSubject: subject, AckPolicy: nats.AckExplicitPolicy,
		AckWait: 30 * time.Second, MaxDeliver: 2, MaxAckPending: 1,
	})
	require.NoError(t, err)

	requests := make(chan capturedRequest, 4)
	replies := make(chan int)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := captureRequest(r)
		if err != nil {
			http.Error(w, "read fixture request", http.StatusBadRequest)
			return
		}
		select {
		case requests <- req:
		case <-r.Context().Done():
			return
		}
		select {
		case status := <-replies:
			w.WriteHeader(status)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(receiver.Close)
	startBridge(t, binary, config.Config{
		Source: connectors.SourceConfig{Type: "nats", Options: map[string]any{
			"address": broker.ClientURL(), "subject": subject, "stream": stream, "consumer": consumer,
		}},
		Runners: []connectors.RunnerConfig{publishHTTP(receiver.URL)},
	})

	payload := []byte{0x00, 0xff, 0x7f, 0x0a}
	published, err := js.Publish(subject, payload)
	require.NoError(t, err)
	require.Equal(t, payload, takeRequest(t, requests).body)
	requireDeliveryPending(t, js, stream, consumer, published.Sequence, 1)

	if rejectFirst {
		replyToDestination(t, replies, http.StatusServiceUnavailable)
		// Redelivery must occur within eventTimeout, before the broker's AckWait.
		require.Equal(t, payload, takeRequest(t, requests).body)
		requireDeliveryPending(t, js, stream, consumer, published.Sequence, 2)
	}

	replyToDestination(t, replies, http.StatusNoContent)
	require.Eventually(t, func() bool {
		info, err := js.ConsumerInfo(stream, consumer)
		return err == nil && info.AckFloor.Stream == published.Sequence && info.NumAckPending == 0
	}, eventTimeout, 35*time.Millisecond, "broker did not settle the published event")
	requireNoRequest(t, requests)
}

func requireDeliveryPending(t *testing.T, js nats.JetStreamContext, stream, consumer string, sequence, delivery uint64) {
	t.Helper()
	info, err := js.ConsumerInfo(stream, consumer)
	require.NoError(t, err)
	require.Equal(t, sequence, info.Delivered.Stream)
	require.Equal(t, delivery, info.Delivered.Consumer)
	require.Less(t, info.AckFloor.Stream, sequence)
	require.Equal(t, 1, info.NumAckPending)
}

func replyToDestination(t *testing.T, replies chan<- int, status int) {
	t.Helper()
	select {
	case replies <- status:
	case <-time.After(eventTimeout):
		t.Fatal("destination request was no longer waiting for a response")
	}
}

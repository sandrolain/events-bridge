package main

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

const holdStream = "HOLD_STREAM"
const holdConsumer = "hold-consumer"
const holdSubject = "hold.events"

func startHoldSource(t *testing.T, ackWait time.Duration, backOff []time.Duration, hold bool) (*NATSSource, <-chan *message.RunnerMessage, *nats.Conn, nats.JetStreamContext) {
	t.Helper()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true,
		StoreDir: jetStreamDir(t), NoSystemAccount: true,
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	require.True(t, srv.ReadyForConnections(5*time.Second))
	addr, ok := srv.Addr().(*net.TCPAddr)
	require.True(t, ok)
	address := "nats://127.0.0.1:" + strconv.Itoa(addr.Port)

	nc, err := nats.Connect(address)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: holdStream, Subjects: []string{holdSubject}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	_, err = js.AddConsumer(holdStream, &nats.ConsumerConfig{
		Durable: holdConsumer, AckPolicy: nats.AckExplicitPolicy, AckWait: ackWait,
		BackOff: backOff, MemoryStorage: true,
	})
	require.NoError(t, err)

	src, err := NewSource(&SourceConfig{Address: address, Subject: holdSubject, Stream: holdStream, Consumer: holdConsumer})
	require.NoError(t, err)
	natsSource := src.(*NATSSource)
	if hold {
		var holder connectors.EventHolder = natsSource
		holder.HoldEvents()
	}
	messages, err := natsSource.Produce(context.Background(), 8)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, natsSource.Close()) })
	return natsSource, messages, nc, js
}

func publishHold(t *testing.T, js nats.JetStreamContext, data string) {
	t.Helper()
	_, err := js.Publish(holdSubject, []byte(data))
	require.NoError(t, err)
}

func receiveHold(t *testing.T, messages <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case msg := <-messages:
		require.NotNil(t, msg)
		return msg
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for JetStream message")
		return nil
	}
}

func requireNoHoldMessage(t *testing.T, messages <-chan *message.RunnerMessage, timeout time.Duration) {
	t.Helper()
	select {
	case msg := <-messages:
		data, _ := msg.GetSourceData()
		t.Fatalf("unexpected redelivery: %q", data)
	case <-time.After(timeout):
	}
}

func TestNATSSourceHoldEventsRenewsCurrentAndQueuedMessages(t *testing.T) {
	_, messages, _, js := startHoldSource(t, time.Second, nil, true)
	publishHold(t, js, "first")
	publishHold(t, js, "queued")
	first := receiveHold(t, messages)
	data, err := first.GetSourceData()
	require.NoError(t, err)
	require.Equal(t, "first", string(data))
	queued := receiveHold(t, messages)
	data, err = queued.GetSourceData()
	require.NoError(t, err)
	require.Equal(t, "queued", string(data))
	requireNoHoldMessage(t, messages, 2100*time.Millisecond)
	require.NoError(t, first.AckSource(true))
	require.NoError(t, queued.AckSource(true))
}

func TestNATSSourceWithoutHoldEventsRedelivers(t *testing.T) {
	_, messages, _, js := startHoldSource(t, time.Second, nil, false)
	publishHold(t, js, "redeliver")
	first := receiveHold(t, messages)
	second := receiveHold(t, messages)
	data, err := second.GetSourceData()
	require.NoError(t, err)
	require.Equal(t, "redeliver", string(data))
	require.NoError(t, first.AckSource(true))
	require.NoError(t, second.AckSource(true))
}

func TestNATSSourceHoldEventsNakStopsRenewalAndRedelivers(t *testing.T) {
	_, messages, _, js := startHoldSource(t, time.Second, nil, true)
	publishHold(t, js, "nak")
	first := receiveHold(t, messages)
	require.NoError(t, first.Nak())
	second := receiveHold(t, messages)
	data, err := second.GetSourceData()
	require.NoError(t, err)
	require.Equal(t, "nak", string(data))
	require.NoError(t, second.AckSource(true))
}

func TestNATSSourceHoldEventsStopsOnClose(t *testing.T) {
	src, messages, _, js := startHoldSource(t, time.Second, nil, true)
	publishHold(t, js, "close")
	_ = receiveHold(t, messages)
	require.NoError(t, src.Close())
	time.Sleep(1100 * time.Millisecond)
	sub, err := js.PullSubscribe(holdSubject, holdConsumer, nats.Bind(holdStream, holdConsumer))
	require.NoError(t, err)
	defer sub.Unsubscribe() //nolint:errcheck
	redelivered, err := sub.Fetch(1, nats.MaxWait(1200*time.Millisecond))
	require.NoError(t, err)
	require.Len(t, redelivered, 1, "message should become eligible after Close stops renewals")
}

func TestNATSSourceHoldEventsUsesShortestBackOff(t *testing.T) {
	_, messages, _, js := startHoldSource(t, 2*time.Second, []time.Duration{300 * time.Millisecond, time.Second}, true)
	publishHold(t, js, "backoff")
	msg := receiveHold(t, messages)
	requireNoHoldMessage(t, messages, 800*time.Millisecond)
	require.NoError(t, msg.AckSource(true))
}

func TestNATSSourceHoldInterval(t *testing.T) {
	require.Equal(t, 100*time.Millisecond, ackRenewInterval(time.Second, []time.Duration{900 * time.Millisecond, 300 * time.Millisecond}))
	require.Equal(t, time.Second/3, ackRenewInterval(time.Second, nil))
	require.Zero(t, ackRenewInterval(0, nil))
}

//go:build integration

package main

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/sandrolain/events-bridge/src/testutil"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
)

func TestKafkaSourceReceivesAfterBrokerRestart(t *testing.T) {
	// The broker advertises its address, so the port must stay the same after the restart.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())
	broker, err := kafka.Run(t.Context(), "confluentinc/confluent-local:7.5.0", testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
		host.PortBindings = network.PortMap{network.MustParsePort("9093/tcp"): {{HostPort: port}}}
	}))
	testcontainers.CleanupContainer(t, broker)
	require.NoError(t, err)
	brokers, err := broker.Brokers(t.Context())
	require.NoError(t, err)

	const topic = "outage-topic"
	writer := &kafkago.Writer{Addr: kafkago.TCP(brokers...), Topic: topic, BatchTimeout: 10 * time.Millisecond, MaxAttempts: 1}
	t.Cleanup(func() { require.NoError(t, writer.Close()) })
	testutil.ReceiveThroughOutage(t, func() testutil.OutageSource {
		source, err := NewSource(&SourceConfig{Brokers: brokers, Topic: topic, GroupID: "outage-group", Partitions: 1, ReplicationFactor: 1, StartOffset: "earliest", MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 500 * time.Millisecond})
		require.NoError(t, err)
		return source.(*KafkaSource)
	}, func(payload string) error {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		return writer.WriteMessages(ctx, kafkago.Message{Value: []byte(payload)})
	}, func() {
		require.NoError(t, broker.Stop(t.Context(), nil))
		require.NoError(t, broker.Start(t.Context()))
	})
}

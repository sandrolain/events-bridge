//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestKafkaSourceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cfg := &SourceConfig{Brokers: kafkaBrokers, GroupID: "rebuild-source-group", Topic: "rebuild-source-topic", StartOffset: "earliest", Partitions: 1, ReplicationFactor: 1}
	for i := 1; i <= 2; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		ch, err := source.Produce(ctx, 2)
		require.NoError(t, err)
		runner, err := NewRunner(&RunnerConfig{Brokers: kafkaBrokers, Topic: cfg.Topic, Partitions: 1, ReplicationFactor: 1})
		require.NoError(t, err)
		body := []byte(fmt.Sprintf("cycle-%d", i))
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: body, data: body}))))
		require.NoError(t, runner.Close())
		got := receiveKafkaMessage(t, ctx, ch)
		data, err := got.GetSourceData()
		require.NoError(t, err)
		require.Equal(t, body, data)
		require.NoError(t, got.Ack(nil))
		require.NoError(t, source.Close())
	}
}

func TestKafkaRunnerBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cfg := &RunnerConfig{Brokers: kafkaBrokers, Topic: "rebuild-runner-topic", Partitions: 1, ReplicationFactor: 1}
	source, err := NewSource(&SourceConfig{Brokers: kafkaBrokers, GroupID: "rebuild-runner-group", Topic: cfg.Topic, StartOffset: "earliest", Partitions: 1, ReplicationFactor: 1})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 2)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	for i := 1; i <= 2; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		body := []byte(fmt.Sprintf("cycle-%d", i))
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: body, data: body}))))
		require.NoError(t, runner.Close())
		got := receiveKafkaMessage(t, ctx, ch)
		data, err := got.GetSourceData()
		require.NoError(t, err)
		require.Equal(t, body, data)
		require.NoError(t, got.Ack(nil))
	}
}

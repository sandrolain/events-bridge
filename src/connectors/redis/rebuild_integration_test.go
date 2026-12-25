//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestRedisPubSubSourceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := &SourceConfig{Address: redisAddress, Channel: "rebuild:pubsub"}
	for i := 1; i <= 2; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		ch, err := source.Produce(ctx, 2)
		require.NoError(t, err)
		time.Sleep(100 * time.Millisecond)
		runner, err := NewRunner(&RunnerConfig{Address: redisAddress, Channel: cfg.Channel})
		require.NoError(t, err)
		body := []byte(fmt.Sprintf("cycle-%d", i))
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: body, data: body}))))
		require.NoError(t, runner.Close())
		select {
		case got := <-ch:
			data, err := got.GetSourceData()
			require.NoError(t, err)
			require.Equal(t, body, data)
		case <-ctx.Done():
			t.Fatal("timeout waiting for Redis pub/sub message")
		}
		require.NoError(t, source.Close())
	}
}

func TestRedisStreamSourceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := &SourceConfig{Address: redisAddress, Stream: "rebuild:stream", StreamDataKey: "data", ConsumerGroup: "rebuild-group", ConsumerName: "rebuild-consumer", LastID: ">"}
	for i := 1; i <= 2; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		ch, err := source.Produce(ctx, 2)
		require.NoError(t, err)
		runner, err := NewRunner(&RunnerConfig{Address: redisAddress, Stream: cfg.Stream, StreamDataKey: cfg.StreamDataKey})
		require.NoError(t, err)
		body := []byte(fmt.Sprintf("cycle-%d", i))
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: body, data: body}))))
		require.NoError(t, runner.Close())
		select {
		case got := <-ch:
			data, err := got.GetSourceData()
			require.NoError(t, err)
			require.Equal(t, body, data)
			require.NoError(t, got.Ack(nil))
		case <-ctx.Done():
			t.Fatal("timeout waiting for Redis stream message")
		}
		require.NoError(t, source.Close())
	}
}

func TestRedisRunnerBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const channel = "rebuild:runner"
	source, err := NewSource(&SourceConfig{Address: redisAddress, Channel: channel})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 2)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	time.Sleep(100 * time.Millisecond)
	for i := 1; i <= 2; i++ {
		runner, err := NewRunner(&RunnerConfig{Address: redisAddress, Channel: channel})
		require.NoError(t, err)
		body := []byte(fmt.Sprintf("cycle-%d", i))
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: body, data: body}))))
		require.NoError(t, runner.Close())
		select {
		case got := <-ch:
			data, err := got.GetSourceData()
			require.NoError(t, err)
			require.Equal(t, body, data)
		case <-ctx.Done():
			t.Fatal("timeout waiting for Redis runner effect")
		}
	}
}

func TestRedisStreamRunnerBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := &RunnerConfig{Address: redisAddress, Stream: "rebuild:runner-stream", StreamDataKey: "data"}
	source, err := NewSource(&SourceConfig{Address: redisAddress, Stream: cfg.Stream, StreamDataKey: cfg.StreamDataKey, ConsumerGroup: "rebuild-runner-group", ConsumerName: "rebuild-runner-consumer", LastID: ">"})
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
		select {
		case got := <-ch:
			data, err := got.GetSourceData()
			require.NoError(t, err)
			require.Equal(t, body, data)
			require.NoError(t, got.Ack(nil))
		case <-ctx.Done():
			t.Fatal("timeout waiting for Redis stream runner effect")
		}
	}
}

func TestRedisServiceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := &ServiceConfig{Address: redisAddress, Timeout: 2 * time.Second}
	for i := 1; i <= 2; i++ {
		service, err := NewService(cfg)
		require.NoError(t, err)
		writer := service.(connectors.KeyValueWriter)
		reader := service.(connectors.KeyValueReader)
		body := []byte(fmt.Sprintf("cycle-%d", i))
		require.NoError(t, writer.Set(ctx, "rebuild:service", body, time.Minute))
		got, found, err := reader.Get(ctx, "rebuild:service")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, body, got)
		require.NoError(t, service.Close())
	}
}

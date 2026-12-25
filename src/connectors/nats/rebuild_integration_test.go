//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestNATSSourceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const subject = "rebuild.source.subject"
	for i := 1; i <= 2; i++ {
		source, err := NewSource(&SourceConfig{Address: natsAddress, Subject: subject, Mode: "subscribe"})
		require.NoError(t, err)
		ch, err := source.Produce(ctx, 2)
		require.NoError(t, err)
		runner, err := NewRunner(&RunnerConfig{Address: natsAddress, Subject: subject, Mode: "publish", Timeout: 5 * time.Second})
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
			t.Fatal("timeout waiting for NATS message")
		}
		require.NoError(t, source.Close())
	}
}

func TestNATSRunnerBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const subject = "rebuild.runner.subject"
	source, err := NewSource(&SourceConfig{Address: natsAddress, Subject: subject, Mode: "subscribe"})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 2)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	for i := 1; i <= 2; i++ {
		runner, err := NewRunner(&RunnerConfig{Address: natsAddress, Subject: subject, Mode: "publish", Timeout: 5 * time.Second})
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
			t.Fatal("timeout waiting for NATS runner effect")
		}
	}
}

func TestNATSServiceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := &ServiceConfig{Address: natsAddress, Bucket: "rebuild_service", Timeout: 5 * time.Second}
	conn, err := nats.Connect(natsAddress)
	require.NoError(t, err)
	defer conn.Close()
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	_, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: cfg.Bucket})
	require.NoError(t, err)
	for i := 1; i <= 2; i++ {
		service, err := NewService(cfg)
		require.NoError(t, err)
		writer := service.(interface {
			Set(context.Context, string, []byte, time.Duration) error
		})
		reader := service.(interface {
			Get(context.Context, string) ([]byte, bool, error)
		})
		key := fmt.Sprintf("cycle-%d", i)
		value := []byte(key)
		require.NoError(t, writer.Set(ctx, key, value, 0))
		got, found, err := reader.Get(ctx, key)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, value, got)
		require.NoError(t, service.Close())
	}
}

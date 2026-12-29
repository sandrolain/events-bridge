package main

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestRedisRunnersApplyTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, conn) }() // never answers
		}
	}()
	cfg := &RunnerConfig{Address: listener.Addr().String(), Channel: "c", Stream: "s", Timeout: 100 * time.Millisecond}
	options, err := buildRedisRunnerOptions(cfg)
	require.NoError(t, err)
	client := redis.NewClient(options)
	defer func() { require.NoError(t, client.Close()) }()
	for name, runner := range map[string]connectors.Runner{
		"channel": &RedisRunner{cfg: cfg, client: client},
		"stream":  &RedisStreamRunner{cfg: cfg, client: client},
	} {
		started := time.Now()
		err := runner.Process(context.Background(), message.NewRunnerInput(newStubRunnerMessage("x", nil)))
		require.Error(t, err, name)
		require.Less(t, time.Since(started), 2*time.Second, name)
	}
}

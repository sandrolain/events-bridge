package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	mqttc "github.com/eclipse/paho.mqtt.golang"
	mmqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func connectTo(ctx context.Context, address string, timeout time.Duration) error {
	opts := mqttc.NewClientOptions().AddBroker("tcp://" + address).SetConnectRetry(true).SetConnectRetryInterval(20 * time.Millisecond)
	lastError := recordConnectErrors(opts)
	return connect(ctx, mqttc.NewClient(opts), timeout, lastError)
}

func TestConnectReportsRefusedCredentials(t *testing.T) {
	server := mmqtt.New(nil) // without an authentication hook the broker refuses every client
	listener := listeners.NewTCP(listeners.Config{ID: "refuse", Address: "127.0.0.1:0"})
	require.NoError(t, server.AddListener(listener))
	require.NoError(t, server.Serve())
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	err := connectTo(context.Background(), listener.Address(), 300*time.Millisecond)
	require.ErrorContains(t, err, "not Authorized")
}

func TestConnectReportsUnreachableBroker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	require.ErrorContains(t, connectTo(context.Background(), listener.Addr().String(), 300*time.Millisecond), "connection refused")
}

func TestConnectStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	require.True(t, errors.Is(connectTo(ctx, testutil.SilentServer(t), time.Minute), context.DeadlineExceeded))
	require.Less(t, time.Since(started), 5*time.Second)
}

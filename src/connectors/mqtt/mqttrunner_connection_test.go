package main

import (
	"context"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

// QoS 0 publishes are dropped by the client while it reconnects, so the runner must not report them as delivered.
func TestMQTTRunnerQoS0FailsWhileBrokerIsDown(t *testing.T) {
	addr, _, stopBroker := startMochiBroker(t)
	runner, err := NewRunner(&RunnerConfig{Address: addr, Topic: "out", QoS: 0, Timeout: time.Second, CleanSession: true})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()

	input := func() *message.RunnerInput {
		return message.NewRunnerInput(message.NewRunnerMessage(&testSrcMsg{data: []byte("x")}))
	}
	require.NoError(t, runner.Process(context.Background(), input()), "publish with the broker up")

	stopBroker()
	client := runner.(*MQTTRunner).client
	require.Eventually(t, func() bool { return !client.IsConnectionOpen() }, 10*time.Second, 10*time.Millisecond)
	require.True(t, client.IsConnected(), "the client should still be reconnecting")

	err = runner.Process(context.Background(), input())
	require.Error(t, err, "a QoS 0 event must not be reported as delivered while the connection is down")
	require.Contains(t, err.Error(), "not open")
}

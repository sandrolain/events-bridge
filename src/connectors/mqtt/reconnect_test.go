package main

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	mqttc "github.com/eclipse/paho.mqtt.golang"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestMQTTSourceSubscribesAgainAfterReconnection(t *testing.T) {
	addr, server, cleanup := startMochiBroker(t)
	defer cleanup()
	source := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "reconnect", "clientId": "reconnect-source", "qos": 1, "cleanSession": true})
	events, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()

	first, ok := server.Clients.Get("reconnect-source")
	require.True(t, ok)
	first.Stop(errors.New("connection dropped by the test"))
	require.Eventually(t, func() bool {
		current, ok := server.Clients.Get("reconnect-source")
		return ok && current != first && len(current.State.Subscriptions.GetAll()) == 1
	}, 10*time.Second, 20*time.Millisecond)

	publisher := mqttc.NewClient(mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("reconnect-publisher"))
	token := publisher.Connect()
	require.True(t, token.WaitTimeout(3*time.Second))
	require.NoError(t, token.Error())
	defer publisher.Disconnect(100)
	publisher.Publish("reconnect", 1, false, "after")
	select {
	case event := <-events:
		data, err := event.GetData()
		require.NoError(t, err)
		require.Equal(t, "after", string(data))
		require.NoError(t, event.Ack(nil))
	case <-time.After(5 * time.Second):
		t.Fatal("no event after the reconnection")
	}
	select {
	case <-events:
		t.Fatal("the event was delivered twice")
	case <-time.After(200 * time.Millisecond):
	}
}

// startSilentBroker accepts MQTT connections and answers nothing after the connection.
func startSilentBroker(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				if _, err := conn.Read(make([]byte, 512)); err != nil {
					return
				}
				if _, err := conn.Write([]byte{0x20, 0x02, 0x00, 0x00}); err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

func TestMQTTRunnerTimeout(t *testing.T) {
	runner, err := NewRunner(&RunnerConfig{Address: startSilentBroker(t), Topic: "out", QoS: 1, Timeout: 100 * time.Millisecond, CleanSession: true})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()
	started := time.Now()
	err = runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(&testSrcMsg{data: []byte("x")})))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), 3*time.Second)
}

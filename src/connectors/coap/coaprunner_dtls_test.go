package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func processDTLS(t *testing.T, address, psk string, timeout time.Duration) error {
	t.Helper()
	runner, err := NewRunner(&CoAPRunnerConfig{Protocol: CoAPProtocolDTLS, Address: address, Path: "/event", Method: "POST", Timeout: timeout, PSKIdentity: "device", PSK: psk})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		done <- runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))))
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout + 5*time.Second):
		t.Fatal("the runner did not respect its timeout")
		return nil
	}
}

func TestCoAPDTLSDeliversOnlyWithTheSameKey(t *testing.T) {
	t.Setenv("COAP_TEST_PSK", "shared key")
	address := freeUDPAddress(t)
	source, err := NewSource(&SourceConfig{Protocol: CoAPProtocolDTLS, Address: address, Path: "/event", Method: "POST", Timeout: 2 * time.Second, MaxPayloadBytes: 100, PSKIdentity: "device", PSK: "env:COAP_TEST_PSK"})
	require.NoError(t, err)
	messages, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	received := make(chan string, 2)
	go func() {
		for msg := range messages {
			data, _ := msg.GetData() //nolint:errcheck // an empty payload fails the assertion
			received <- string(data)
			_ = msg.Ack(nil) //nolint:errcheck // the runner reports a missing response
		}
	}()
	t.Cleanup(func() { require.NoError(t, source.Close()) })

	require.Error(t, processDTLS(t, address, "wrong key", 300*time.Millisecond))
	require.NoError(t, processDTLS(t, address, "shared key", 5*time.Second))
	require.Equal(t, "event", <-received)
	require.Empty(t, received)
}

func TestCoAPDTLSRunnerTimesOutWhenServerIsSilent(t *testing.T) {
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	require.Error(t, processDTLS(t, server.LocalAddr().String(), "shared key", 300*time.Millisecond))
}

package main

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	coapmessage "github.com/plgd-dev/go-coap/v3/message"
	coapcodes "github.com/plgd-dev/go-coap/v3/message/codes"
	coapudp "github.com/plgd-dev/go-coap/v3/udp"
	"github.com/stretchr/testify/require"

	"github.com/sandrolain/events-bridge/src/message"
)

func freeUDPAddress(t *testing.T) string {
	t.Helper()
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer packet.Close() //nolint:errcheck
	return packet.LocalAddr().String()
}

// postUntilTimeout sends a request that nobody settles and returns once the client has the
// Gateway Timeout response. The message is still in the source channel.
func postUntilTimeout(t *testing.T, addr string, payload []byte, query string) {
	t.Helper()
	client, err := coapudp.Dial(addr)
	require.NoError(t, err)
	defer client.Close() //nolint:errcheck
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	option := coapmessage.Option{ID: coapmessage.URIQuery, Value: []byte(query)}
	resp, err := client.Post(ctx, testPath, coapmessage.AppJSON, bytes.NewReader(payload), option)
	require.NoError(t, err)
	require.Equal(t, coapcodes.GatewayTimeout, resp.Code())
}

func TestCoAPSourceSettlementReturnsAfterTimeout(t *testing.T) {
	tests := map[string]func(*message.RunnerMessage) error{
		"ack with reply":    func(msg *message.RunnerMessage) error { return msg.Ack(&message.Reply{Data: []byte("late")}) },
		"ack without reply": func(msg *message.RunnerMessage) error { return msg.Ack(nil) },
		"nak":               func(msg *message.RunnerMessage) error { return msg.Nak() },
	}
	for name, settle := range tests {
		t.Run(name, func(t *testing.T) {
			addr := freeUDPAddress(t)
			messages, stop := startCoAPSource(t, CoAPProtocolUDP, addr, "POST", 50*time.Millisecond)
			defer stop()
			postUntilTimeout(t, addr, []byte("{}"), "n=1")
			msg := <-messages

			settled := make(chan error, 1)
			go func() { settled <- settle(msg) }()
			select {
			case err := <-settled:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("settlement blocked after the request timed out")
			}
		})
	}
}

func TestCoAPSourceMessageKeepsRequestAfterTimeout(t *testing.T) {
	addr := freeUDPAddress(t)
	messages, stop := startCoAPSource(t, CoAPProtocolUDP, addr, "POST", 50*time.Millisecond)
	defer stop()

	// go-coap recycles a request when its handler returns, so later requests can reuse it.
	postUntilTimeout(t, addr, nil, "n=1")
	first := <-messages
	postUntilTimeout(t, addr, []byte("second"), "n=2")
	second := <-messages

	metadata, err := first.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, "n=1", metadata[coapmessage.URIQuery.String()])
	data, err := first.GetData()
	require.NoError(t, err)
	require.Empty(t, data)
	require.NotEmpty(t, first.GetID())

	metadata, err = second.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, "n=2", metadata[coapmessage.URIQuery.String()])
	require.NotEqual(t, first.GetID(), second.GetID())
}

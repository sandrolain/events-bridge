package main

import (
	"net"
	"testing"
	"time"

	piondtls "github.com/pion/dtls/v3"
	coapcodes "github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/stretchr/testify/require"

	"github.com/sandrolain/events-bridge/src/message"
)

const (
	blockSize       = 1024
	limitTestPSK    = "limit-test-key"
	limitTestPSKID  = "limit-test"
	limitTestPath   = "/up"
	blockSZX1024    = 6
	coapHeaderBytes = 4
)

// sendBlock sends one 1024-byte Block1 part of a POST and returns the response code. It writes the
// packet by hand, because a client library would stop or adapt the transfer by itself.
func sendBlock(t *testing.T, conn net.Conn, num byte, more bool) coapcodes.Code {
	t.Helper()
	block := num<<4 | blockSZX1024
	if more {
		block |= 1 << 3
	}
	packet := []byte{
		0x42, byte(coapcodes.POST), 0, num + 1, 0xCA, 0xFE, // confirmable, message ID, token
		0xB2, 'u', 'p', // Uri-Path (11)
		0xD1, 27 - 11 - 13, block, // Block1 (27)
		0xFF, // payload marker
	}
	packet = append(packet, make([]byte, blockSize)...)

	require.NoError(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
	_, err := conn.Write(packet)
	require.NoError(t, err)
	response := make([]byte, 2048)
	n, err := conn.Read(response)
	require.NoError(t, err)
	require.GreaterOrEqual(t, n, coapHeaderBytes)
	return coapcodes.Code(response[1])
}

func startLimitedSource(t *testing.T, protocol CoAPProtocol, limit int) (<-chan *message.RunnerMessage, net.Conn) {
	t.Helper()
	addr := freeUDPAddress(t)
	cfg := &SourceConfig{
		Protocol: protocol, Address: addr, Path: limitTestPath, Method: "POST",
		Timeout: 2 * time.Second, MaxPayloadBytes: limit,
	}
	if protocol == CoAPProtocolDTLS {
		cfg.PSK, cfg.PSKIdentity = limitTestPSK, limitTestPSKID
	}
	source, err := NewSource(cfg)
	require.NoError(t, err)
	messages, err := source.Produce(t.Context(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })

	remote, err := net.ResolveUDPAddr("udp", addr)
	require.NoError(t, err)
	var conn net.Conn
	if protocol == CoAPProtocolDTLS {
		conn, err = piondtls.Dial("udp", remote, &piondtls.Config{ //nolint:staticcheck // same API as the connector
			PSK:             func([]byte) ([]byte, error) { return []byte(limitTestPSK), nil },
			PSKIdentityHint: []byte(limitTestPSKID),
			CipherSuites:    []piondtls.CipherSuiteID{piondtls.TLS_PSK_WITH_AES_128_GCM_SHA256},
		})
	} else {
		conn, err = net.DialUDP("udp", nil, remote)
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return messages, conn
}

// The limit must stop a block-wise upload at the block that passes it. A check on the complete body
// comes too late: a client can make the server keep every block without ever sending the last one.
func TestCoAPSourceStopsBlockwiseUploadAtTheLimit(t *testing.T) {
	for _, protocol := range []CoAPProtocol{CoAPProtocolUDP, CoAPProtocolDTLS} {
		t.Run(string(protocol), func(t *testing.T) {
			messages, conn := startLimitedSource(t, protocol, blockSize+128)
			require.Equal(t, coapcodes.Continue, sendBlock(t, conn, 0, true))
			require.Equal(t, coapcodes.RequestEntityTooLarge, sendBlock(t, conn, 1, true))
			require.Empty(t, messages)
		})
	}
}

func TestCoAPSourceAcceptsBlockwiseUploadWithinTheLimit(t *testing.T) {
	for _, protocol := range []CoAPProtocol{CoAPProtocolUDP, CoAPProtocolDTLS} {
		t.Run(string(protocol), func(t *testing.T) {
			messages, conn := startLimitedSource(t, protocol, 2*blockSize)
			size := make(chan int, 1)
			go func() {
				msg := <-messages
				data, err := msg.GetSourceData()
				if err != nil || msg.Ack(nil) != nil {
					size <- -1
					return
				}
				size <- len(data)
			}()
			require.Equal(t, coapcodes.Continue, sendBlock(t, conn, 0, true))
			require.Equal(t, coapcodes.Changed, sendBlock(t, conn, 1, false))
			require.Equal(t, 2*blockSize, <-size)
		})
	}
}

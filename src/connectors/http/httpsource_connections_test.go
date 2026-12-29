package main

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const slowRequestPrefix = "POST / HTTP/1.1\r\nHost: x\r\n"

func startConnectionSource(t *testing.T, opts map[string]any) string {
	t.Helper()
	opts["address"] = "127.0.0.1:0"
	source := mustNewHTTPSource(t, opts)
	events, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	go func() {
		for event := range events {
			_ = event.Ack(nil)
		}
	}()
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	return source.listener.Addr().String()
}

func dialAndSend(t *testing.T, address, text string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Write([]byte(text))
	require.NoError(t, err)
	return conn
}

func TestHTTPSourceSlowConnectionsDoNotBlockOthers(t *testing.T) {
	address := startConnectionSource(t, map[string]any{"maxConcurrentRequests": 2})
	for range 5 {
		dialAndSend(t, address, slowRequestPrefix)                               // unfinished header
		dialAndSend(t, address, slowRequestPrefix+"Content-Length: 100\r\n\r\n") // missing body
		idle := dialAndSend(t, address, slowRequestPrefix+"Content-Length: 0\r\n\r\n")
		response, err := http.ReadResponse(bufio.NewReader(idle), nil)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
	}
	response, err := http.Post("http://"+address, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	require.Equal(t, http.StatusAccepted, response.StatusCode)
}

func TestHTTPSourceClosesSlowAndIdleConnections(t *testing.T) {
	address := startConnectionSource(t, map[string]any{"readTimeout": "200ms", "idleTimeout": "200ms"})
	for name, text := range map[string]string{
		"header": slowRequestPrefix,
		"body":   slowRequestPrefix + "Content-Length: 100\r\n\r\nab",
		"idle":   slowRequestPrefix + "Content-Length: 0\r\n\r\n",
	} {
		conn := dialAndSend(t, address, text)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		answer, err := io.ReadAll(conn) // ends when the server closes the connection
		require.NoError(t, err, name)
		if name == "idle" {
			require.Contains(t, string(answer), "202", name)
		} else {
			require.Contains(t, string(answer), "408", name)
		}
	}
}

package main

import (
	"testing"
	"time"

	mmqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/sandrolain/events-bridge/src/message"
)

// startMochi starts an in-process mochi-mqtt broker on an ephemeral port.
// Returns address (host:port) and a cleanup function.
func startMochi(t *testing.T) (string, func()) {
	t.Helper()
	addr, _, cleanup := startMochiBroker(t)
	return addr, cleanup
}

func startMochiBroker(t *testing.T) (string, *mmqtt.Server, func()) {
	t.Helper()
	server := mmqtt.New(nil)
	if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatalf("failed to add hook: %v", err)
	}

	tcp := listeners.NewTCP(listeners.Config{ID: "t1", Address: "127.0.0.1:0"})
	if err := server.AddListener(tcp); err != nil {
		t.Fatalf("add listener: %v", err)
	}

	go func() {
		if err := server.Serve(); err != nil {
			t.Logf("server error: %v", err)
		}
	}()
	time.Sleep(100 * time.Millisecond)

	cleanup := func() {
		if err := server.Close(); err != nil {
			t.Logf("failed to close server: %v", err)
		}
	}
	return tcp.Address(), server, cleanup
}

func reserveMochiPacketID(t *testing.T, server *mmqtt.Server, clientID string) {
	t.Helper()
	client, ok := server.Clients.Get(clientID)
	if !ok {
		t.Fatalf("missing broker session %q", clientID)
	}
	// Mochi 2.7.9 incorrectly checks server-side inflight PUBLISH IDs when
	// processing SUBSCRIBE. Leave ID 1 free for Paho's first SUBSCRIBE on resume.
	if _, err := client.NextPacketID(); err != nil {
		t.Fatal(err)
	}
}

func waitForMochiInflight(t *testing.T, server *mmqtt.Server, clientID string, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if client, ok := server.Clients.Get(clientID); ok && client.State.Inflight.Len() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("broker session %q did not reach %d inflight messages", clientID, want)
}

// testSrcMsg is a minimal implementation of message.SourceMessage for tests
type testSrcMsg struct {
	data []byte
	meta map[string]string
}

func (t *testSrcMsg) GetID() []byte                           { return []byte{0, 1} }
func (t *testSrcMsg) GetMetadata() (map[string]string, error) { return t.meta, nil }
func (t *testSrcMsg) GetData() ([]byte, error)                { return t.data, nil }
func (t *testSrcMsg) Ack(data *message.Reply) error           { return nil }
func (t *testSrcMsg) Nak() error                              { return nil }

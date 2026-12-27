package main

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

// mock implementing mqtt.Message
type mockMQTTMessage struct {
	id      uint16
	topic   string
	payload []byte
	acks    atomic.Int32
}

func (m *mockMQTTMessage) Duplicate() bool            { return false }
func (m *mockMQTTMessage) Qos() byte                  { return 0 }
func (m *mockMQTTMessage) Retained() bool             { return false }
func (m *mockMQTTMessage) Topic() string              { return m.topic }
func (m *mockMQTTMessage) MessageID() uint16          { return m.id }
func (m *mockMQTTMessage) Payload() []byte            { return m.payload }
func (m *mockMQTTMessage) Ack()                       { m.acks.Add(1) }
func (m *mockMQTTMessage) Read(_ []byte) (int, error) { return 0, nil }

func TestMQTTMessageBasics(t *testing.T) {
	orig := &mockMQTTMessage{id: 0x1234, topic: "test/topic", payload: []byte("hello")}
	mm := &MQTTMessage{
		orig: orig,
		done: make(chan message.ResponseStatus, 3),
		metadata: map[string]string{
			"topic": "test/topic",
		},
	}

	id := mm.GetID()
	if len(id) != 2 || id[0] != 0x12 || id[1] != 0x34 {
		t.Fatalf("unexpected id bytes: %v", id)
	}

	meta, err := mm.GetMetadata()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta["topic"] != "test/topic" {
		t.Fatalf("unexpected metadata topic: %v", meta["topic"])
	}

	data, err := mm.GetData()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(data) != "hello" {
		t.Fatalf("unexpected data: %s", string(data))
	}

	// Ack/Nak should be non-blocking thanks to buffered chan
	if err := mm.Ack(nil); err != nil {
		t.Fatalf("ack error: %v", err)
	}
	if err := mm.Nak(); err != nil {
		t.Fatalf("nak error: %v", err)
	}

	// Reply is a no-op, must not error
	if err := mm.Ack(&message.Reply{Data: []byte("resp")}); err != nil {
		t.Fatalf("reply error: %v", err)
	}
}

func TestSettlementAfterTimeoutAndFirstDisposition(t *testing.T) {
	for _, first := range []string{"ack", "nak"} {
		t.Run(first, func(t *testing.T) {
			orig := &mockMQTTMessage{}
			m := &MQTTMessage{orig: orig, done: make(chan message.ResponseStatus)}
			finished := make(chan struct{})
			go func() {
				if first == "ack" {
					_ = m.Ack(nil)
					_ = m.Nak()
				} else {
					_ = m.Nak()
					_ = m.Ack(nil)
				}
				close(finished)
			}()
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("settlement blocked after handler returned")
			}
			want := int32(0)
			if first == "ack" {
				want = 1
			}
			if got := orig.acks.Load(); got != want {
				t.Fatalf("acknowledgements = %d, want %d", got, want)
			}
		})
	}
}

func TestMQTTMessageReturnsDefensiveSensitiveKeyListAndDoesNotBlockOnFullChannel(t *testing.T) {
	original := &mockMQTTMessage{id: 8}
	sensitive := []string{"auth", "token"}
	done := make(chan message.ResponseStatus, 1)
	done <- message.ResponseStatusNak
	msg := &MQTTMessage{orig: original, done: done, sensitive: sensitive}

	keys := msg.SensitiveMetadataKeys()
	keys[0] = "changed"
	if got := msg.SensitiveMetadataKeys(); got[0] != "auth" || got[1] != "token" {
		t.Fatalf("SensitiveMetadataKeys() = %v after caller mutation; want configured keys", got)
	}
	if err := msg.Ack(nil); err != nil {
		t.Fatalf("Ack() with a full settlement channel = %v", err)
	}
	if got := original.acks.Load(); got != 1 {
		t.Fatalf("acknowledgement count = %d; want 1", got)
	}
	if got := <-done; got != message.ResponseStatusNak {
		t.Fatalf("preexisting settlement = %v; want NAK", got)
	}
}

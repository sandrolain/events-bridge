package main

import (
	"sync"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &MQTTMessage{}

type MQTTMessage struct {
	once     sync.Once
	orig     mqtt.Message
	done     chan message.ResponseStatus
	metadata map[string]string
	// sensitive holds the configured metadata keys that carry credentials.
	sensitive []string
}

// SensitiveMetadataKeys returns the configured credential metadata names of this message.
func (m *MQTTMessage) SensitiveMetadataKeys() []string {
	return append([]string(nil), m.sensitive...)
}

func (m *MQTTMessage) GetID() []byte {
	id := m.orig.MessageID()
	return []byte{byte(id >> 8), byte(id & 0xff)}
}

func (m *MQTTMessage) GetMetadata() (map[string]string, error) {
	// Return pre-validated metadata (already enriched with JWT claims if configured)
	return m.metadata, nil
}

func (m *MQTTMessage) GetData() ([]byte, error) {
	return m.orig.Payload(), nil
}

func (m *MQTTMessage) Ack(data *message.Reply) error {
	// MQTT doesn't support reply in ack
	m.once.Do(func() {
		m.orig.Ack()
		select {
		case m.done <- message.ResponseStatusAck:
		default:
		}
	})
	return nil
}

func (m *MQTTMessage) Nak() error {
	m.once.Do(func() {
		select {
		case m.done <- message.ResponseStatusNak:
		default:
		}
	})
	return nil
}

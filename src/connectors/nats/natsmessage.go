package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sandrolain/events-bridge/src/message"
)

const NatsMessageIdHeader = "Nats-Msg-Id"
const requestProcessingError = `{"error":"request processing failed"}`

var _ message.SourceMessage = &NATSMessage{}
var _ message.SourceMessage = &NATSKVMessage{}

type NATSMessage struct {
	msg          *nats.Msg
	requestMode  bool
	metadata     map[string]string
	sensitive    []string
	stopHold     func()
	stopHoldOnce sync.Once
}

// SensitiveMetadataKeys returns the configured credential header names of this message.
func (m *NATSMessage) SensitiveMetadataKeys() []string {
	return append([]string(nil), m.sensitive...)
}

func (m *NATSMessage) GetID() []byte {
	return []byte(m.msg.Header.Get(NatsMessageIdHeader))
}

func (m *NATSMessage) W3CTraceContext() map[string]string {
	return message.TraceContextFrom(func(key string) (string, bool) {
		value := m.msg.Header.Get(key)
		return value, value != ""
	})
}

func (m *NATSMessage) GetMetadata() (map[string]string, error) {
	// Return pre-validated metadata (already enriched with JWT claims if configured)
	return m.metadata, nil
}

func (m *NATSMessage) GetData() ([]byte, error) {
	return m.msg.Data, nil
}

func (m *NATSMessage) Ack(data *message.Reply) error {
	m.stopRenewal()
	if m.requestMode {
		if data == nil || m.msg.Reply == "" {
			return nil
		}
		return m.msg.Respond(data.Data)
	}

	// Standard NATS message handling
	if m.msg.Reply == "" {
		return nil
	}
	if data != nil {
		// Send reply data if provided
		if err := m.msg.Respond(data.Data); err != nil {
			return err
		}
	}
	return m.msg.Ack()
}

func (m *NATSMessage) Nak() error {
	m.stopRenewal()
	if m.requestMode {
		return respondRequestError(m.msg)
	}
	if m.msg.Reply == "" {
		return nil
	}
	return m.msg.Nak()
}

func (m *NATSMessage) stopRenewal() {
	if m.stopHold != nil {
		m.stopHoldOnce.Do(m.stopHold)
	}
}

func respondRequestError(msg *nats.Msg) error {
	if msg.Reply == "" {
		return nil
	}
	return msg.Respond([]byte(requestProcessingError))
}

// NATSKVMessage represents a NATS KV bucket entry change.
type NATSKVMessage struct {
	entry nats.KeyValueEntry
}

func (m *NATSKVMessage) GetID() []byte {
	return []byte(fmt.Sprintf("%s:%d", m.entry.Key(), m.entry.Revision()))
}

func (m *NATSKVMessage) GetMetadata() (map[string]string, error) {
	metadata := map[string]string{
		"key":       m.entry.Key(),
		"bucket":    m.entry.Bucket(),
		"revision":  fmt.Sprintf("%d", m.entry.Revision()),
		"operation": m.entry.Operation().String(),
	}
	if m.entry.Created().Unix() > 0 {
		metadata["created"] = m.entry.Created().Format(time.RFC3339)
	}
	return metadata, nil
}

func (m *NATSKVMessage) GetData() ([]byte, error) {
	return m.entry.Value(), nil
}

func (m *NATSKVMessage) Ack(*message.Reply) error {
	// KV entries don't support acknowledgment
	return nil
}

func (m *NATSKVMessage) Nak() error {
	// KV entries don't support negative acknowledgment
	return nil
}

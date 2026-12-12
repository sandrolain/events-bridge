package main

import (
	"fmt"
	"strings"

	"cloud.google.com/go/pubsub/v2"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &PubSubMessage{}

type PubSubMessage struct {
	msg *pubsub.Message
}

func (m *PubSubMessage) GetID() []byte {
	return []byte(m.msg.ID)
}

func (m *PubSubMessage) W3CTraceContext() map[string]string {
	return map[string]string{
		"traceparent": m.msg.Attributes["traceparent"],
		"tracestate":  m.msg.Attributes["tracestate"],
	}
}

func (m *PubSubMessage) GetMetadata() (map[string]string, error) {
	attributes := make(map[string]string, len(m.msg.Attributes))
	for key, value := range m.msg.Attributes {
		if strings.EqualFold(key, "traceparent") || strings.EqualFold(key, "tracestate") {
			continue
		}
		attributes[key] = value
	}
	return map[string]string{"attributes": fmt.Sprint(attributes)}, nil
}

func (m *PubSubMessage) GetData() ([]byte, error) {
	return m.msg.Data, nil
}

func (m *PubSubMessage) Ack(data *message.ReplyData) error {
	// Google Pub/Sub doesn't support reply
	m.msg.Ack()
	return nil
}

func (m *PubSubMessage) Nak() error {
	m.msg.Nack()
	return nil
}

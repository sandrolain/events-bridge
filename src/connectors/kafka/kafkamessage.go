package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/segmentio/kafka-go"
)

var _ message.SourceMessage = &KafkaMessage{}

type KafkaMessage struct {
	msg    *kafka.Message
	reader *kafka.Reader
}

func (m *KafkaMessage) GetID() []byte {
	return m.msg.Key
}

func (m *KafkaMessage) W3CTraceContext() map[string]string {
	headers := make(map[string]string, len(m.msg.Headers))
	for _, header := range m.msg.Headers {
		headers[strings.ToLower(header.Key)] = string(header.Value)
	}
	return message.TraceContextFromMap(headers)
}

func (m *KafkaMessage) GetMetadata() (map[string]string, error) {
	return map[string]string{
		"topic":     m.msg.Topic,
		"partition": fmt.Sprint(m.msg.Partition),
		"offset":    fmt.Sprint(m.msg.Offset),
	}, nil
}

func (m *KafkaMessage) GetData() ([]byte, error) {
	return m.msg.Value, nil
}

func (m *KafkaMessage) Ack(data *message.Reply) error {
	// Kafka doesn't support reply in ack
	if m.reader == nil {
		return nil
	}
	err := m.reader.CommitMessages(context.Background(), *m.msg)
	if err != nil {
		return err
	}
	return nil
}

func (m *KafkaMessage) Nak() error {
	return nil
}

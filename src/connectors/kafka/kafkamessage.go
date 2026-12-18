package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/segmentio/kafka-go"
)

var _ message.SourceMessage = &KafkaMessage{}

type KafkaMessage struct {
	msg     *kafka.Message
	reader  *kafka.Reader
	tracker *offsetTracker
	tracked *trackedOffset
	commit  func(kafka.Message) error
	log     *slog.Logger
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
	if m.tracker != nil {
		return m.tracker.ack(m.tracked, m.commit)
	}
	var err error
	if m.commit != nil {
		err = m.commit(*m.msg)
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err = m.reader.CommitMessages(ctx, *m.msg)
	}
	if err != nil {
		return err
	}
	return nil
}

func (m *KafkaMessage) Nak() error {
	if m.tracker != nil {
		m.tracker.nak(m.tracked)
		if m.log != nil {
			m.log.Error("Kafka message was NAKed; partition commits are blocked", "topic", m.msg.Topic, "partition", m.msg.Partition, "offset", m.msg.Offset)
		}
	}
	return nil
}

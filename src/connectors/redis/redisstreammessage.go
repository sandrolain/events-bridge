package main

import (
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &RedisStreamMessage{}

type RedisStreamMessage struct {
	msg     redis.XMessage
	dataKey string
}

func (m *RedisStreamMessage) GetID() []byte {
	return []byte(m.msg.ID)
}

func (m *RedisStreamMessage) W3CTraceContext() map[string]string {
	fields := make(map[string]string, 2)
	for _, key := range []string{"traceparent", "tracestate"} {
		if value, ok := m.msg.Values[key]; ok {
			fields[key] = fmt.Sprint(value)
		}
	}
	return fields
}

func (m *RedisStreamMessage) GetMetadata() (map[string]string, error) {
	meta := map[string]string{"id": m.msg.ID}
	for k, v := range m.msg.Values {
		if k == "traceparent" || k == "tracestate" {
			continue
		}
		meta[k] = fmt.Sprintf("%v", v)
	}
	return meta, nil
}

func (m *RedisStreamMessage) GetData() ([]byte, error) {
	dataKey := m.dataKey
	if dataKey == "" {
		dataKey = "data"
	}
	if v, ok := m.msg.Values[dataKey]; ok {
		switch val := v.(type) {
		case string:
			return []byte(val), nil
		case []byte:
			return val, nil
		}
	}
	return nil, fmt.Errorf("no data field in stream message")
}

func (m *RedisStreamMessage) Ack(data *message.ReplyData) error {
	// Redis streams don't support reply
	return nil
}

func (m *RedisStreamMessage) Nak() error {
	return nil
}

package main

import (
	"fmt"
	"sync"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &RedisStreamMessage{}
var _ message.ReplyPreparationFailureHandler = &RedisStreamMessage{}

type RedisStreamMessage struct {
	msg     redis.XMessage
	dataKey string
	ack     func() error
	nak     func() error
	mu      sync.Mutex
	settled bool
}

func (m *RedisStreamMessage) GetID() []byte {
	return []byte(m.msg.ID)
}

func (m *RedisStreamMessage) W3CTraceContext() map[string]string {
	return message.TraceContextFrom(func(key string) (string, bool) {
		value, ok := m.msg.Values[key]
		return fmt.Sprint(value), ok
	})
}

func (m *RedisStreamMessage) GetMetadata() (map[string]string, error) {
	meta := map[string]string{"id": m.msg.ID}
	for k, v := range m.msg.Values {
		if message.IsTraceHeader(k) {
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

func (m *RedisStreamMessage) Ack(data *message.Reply) error {
	// Redis streams don't support reply
	return m.settle(m.ack)
}

func (m *RedisStreamMessage) Nak() error {
	return m.settle(m.nak)
}

func (m *RedisStreamMessage) ReplyPreparationFailed(_ error) error {
	return m.Nak()
}

func (m *RedisStreamMessage) settle(fn func() error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.settled {
		return nil
	}
	if fn == nil {
		m.settled = true
		return nil
	}
	if err := fn(); err != nil {
		return err
	}
	m.settled = true
	return nil
}

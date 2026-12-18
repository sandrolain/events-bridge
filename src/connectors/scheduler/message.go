package main

import (
	"sync"

	"github.com/sandrolain/events-bridge/src/message"
)

type scheduleMessage struct {
	id       string
	data     []byte
	metadata map[string]string
	once     sync.Once
	settle   func(bool)
}

func newScheduleMessage(id string, data []byte, metadata map[string]string, settle func(bool)) *scheduleMessage {
	return &scheduleMessage{id: id, data: append([]byte(nil), data...), metadata: metadata, settle: settle}
}
func (m *scheduleMessage) GetID() []byte                           { return []byte(m.id) }
func (m *scheduleMessage) GetData() ([]byte, error)                { return append([]byte(nil), m.data...), nil }
func (m *scheduleMessage) GetMetadata() (map[string]string, error) { return clone(m.metadata), nil }
func (m *scheduleMessage) Ack(*message.Reply) error {
	m.once.Do(func() { m.settle(false) })
	return nil
}
func (m *scheduleMessage) Nak() error { m.once.Do(func() { m.settle(true) }); return nil }

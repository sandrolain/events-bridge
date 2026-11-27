package connectors

import (
	"github.com/sandrolain/events-bridge/src/message"
)

const NewSourceMethodName = "NewSource"
const NewSourceConfigName = "NewSourceConfig"

type Source interface {
	Produce(int) (<-chan *message.RunnerMessage, error)
	Close() error
}

// SettlementCapabilities reports which settlement operations a configured source implements.
// These values do not imply durable delivery, redelivery, or exactly-once processing.
type SettlementCapabilities struct {
	Ack   bool
	Nak   bool
	Reply bool
}

// SettlementCapabilitiesProvider is optionally implemented by sources that can report
// their configured ACK, NAK, and reply support.
type SettlementCapabilitiesProvider interface {
	SettlementCapabilities() SettlementCapabilities
}

type SourceConfig struct {
	Type   string `yaml:"type" json:"type" validate:"required"`
	Buffer int    `yaml:"buffer" json:"buffer" validate:"min=0"`
	Reply  bool   `yaml:"reply" json:"reply"`
	// Generic options passed to connector plugins. Preferred over typed fields below.
	Options map[string]any `yaml:"options" json:"options"`
}

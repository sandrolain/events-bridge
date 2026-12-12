package connectors

import (
	"context"
	"log/slog"

	"github.com/sandrolain/events-bridge/src/message"
)

const NewSourceMethodName = "NewSource"
const NewSourceConfigName = "NewSourceConfig"

type Source interface {
	Produce(context.Context, int) (<-chan *message.RunnerMessage, error)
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
	Type              string `yaml:"type" json:"type" validate:"required"`
	Buffer            int    `yaml:"buffer" json:"buffer" validate:"min=0"`
	Reply             bool   `yaml:"reply" json:"reply"`
	CaptureLogs       bool   `yaml:"captureLogs" json:"captureLogs"`
	TrustTraceContext bool   `yaml:"trustTraceContext" json:"trustTraceContext"`
	// Generic options passed to connector plugins. Preferred over typed fields below.
	Options map[string]any `yaml:"options" json:"options"`
}

type loggerContextKey struct{}

// WithLogger supplies the component-scoped slog logger required by source and
// runner plugins. Plugins should use it for all application records.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	if logger == nil {
		logger = slog.Default()
	}
	return context.WithValue(ctx, loggerContextKey{}, logger)
}

// LoggerFromContext returns the component-scoped logger supplied by the bridge.
func LoggerFromContext(ctx context.Context) *slog.Logger {
	if ctx != nil {
		if logger, ok := ctx.Value(loggerContextKey{}).(*slog.Logger); ok && logger != nil {
			return logger
		}
	}
	return slog.Default()
}

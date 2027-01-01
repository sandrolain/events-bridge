package connectors

import (
	"context"
	"errors"
	"log/slog"

	"github.com/sandrolain/events-bridge/src/message"
)

const NewSourceMethodName = "NewSource"
const NewSourceConfigName = "NewSourceConfig"
const NewBuildSourceMethodName = "NewBuildSource"
const NewBuildSourceConfigName = "NewBuildSourceConfig"

type Source interface {
	Produce(context.Context, int) (<-chan *message.RunnerMessage, error)
	Close() error
}

// BuildSource acquires a bounded immutable source snapshot in an empty directory
// owned by the caller. The caller removes the directory after its build lifecycle.
type BuildSource interface {
	Snapshot(context.Context, string) (BuildSnapshot, error)
	Close() error
}

// RevisionProvider is optionally implemented by a build source that can report its current
// revision without materializing a snapshot. Revision must return the same identity as
// BuildSnapshot.Revision for the same source state.
type RevisionProvider interface {
	Revision(context.Context) (string, error)
}

// NewBuildSourceMethodFunc is the constructor signature exported by build-source plugins.
type NewBuildSourceMethodFunc = func(any) (BuildSource, error)

// BuildSnapshot identifies the directory contents by a stable source revision.
type BuildSnapshot struct {
	Directory string
	Revision  string
}

// BuildSourceConfig selects a build-source plugin and passes its provider-specific options.
type BuildSourceConfig struct {
	Type    string         `yaml:"type" json:"type" mapstructure:"type" validate:"required"`
	Options map[string]any `yaml:"options" json:"options" mapstructure:"options"`
}

// SettlementCapabilities reports which settlement operations a configured source implements.
// These values do not imply durable delivery, redelivery, or exactly-once processing.
type SettlementCapabilities struct {
	Ack   bool
	Nak   bool
	Reply bool
}

// SettlementCapabilitiesProvider is optionally implemented by sources or their configurations
// to report configured ACK, NAK, and reply support, including during offline checks.
type SettlementCapabilitiesProvider interface {
	SettlementCapabilities() SettlementCapabilities
}

// SourceReplyRequirement is optionally implemented by the configuration of a source that cannot
// work unless source.reply is enabled.
type SourceReplyRequirement interface {
	RequiresSourceReply() bool
}

// HoldChecker is optionally implemented by the configuration of a source or runner that cannot
// always work with retry.maxElapsed, which keeps an event unsettled while a destination is down.
// CheckHold returns the reason when the configured component cannot.
type HoldChecker interface {
	CheckHold() error
}

// ErrCallerWaiting is returned by CheckHold for a source whose caller waits for the result.
var ErrCallerWaiting = errors.New("a caller waits for the result of each event")

// EventHolder is optionally implemented by sources that must act to keep an event that stays
// unsettled for long, so that the server does not deliver it again. The bridge calls HoldEvents
// before Produce when a runner uses retry.maxElapsed.
type EventHolder interface {
	HoldEvents()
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

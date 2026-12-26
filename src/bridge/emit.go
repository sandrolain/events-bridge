package bridge

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

type emitRunner struct {
	captureLogs bool
	bridge      *EventsBridge
	options     *config.EmitOptions
	stage       string
	index       int
}

func (r *emitRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	outcome := telemetry.EventEmitFailed
	defer func() {
		if observer, ok := r.bridge.observer().(telemetry.EventEmitObserver); ok {
			observer.EventEmit(outcome)
		}
	}()
	envelope, _, err := buildEventEnvelope(
		msg,
		r.bridge.source,
		r.bridge.cfg.Source.Type,
		r.bridge.pipeline,
		r.stage,
		r.index,
		r.options.Topic,
		r.options.EventType,
		r.options.Metadata,
		message.W3CTraceHeaders(ctx),
	)
	if err != nil {
		return fmt.Errorf("build emitted event: %w", err)
	}
	body, err := encodeEventEnvelope(envelope)
	if err != nil {
		return fmt.Errorf("encode emitted event: %w", err)
	}
	if err := r.bridge.broker.Publish(ctx, r.options.Topic, body, r.options.Timeout); err != nil {
		return fmt.Errorf("publish emitted event to topic %q: %w", r.options.Topic, err)
	}
	logger, level := r.bridge.logger, slog.LevelDebug
	if r.captureLogs {
		logger, level = connectors.LoggerFromContext(ctx), slog.LevelInfo
	}
	logger.Log(ctx, level, "event emitted", eventLogFields(envelope.Metadata)...)
	outcome = telemetry.EventEmitStored
	return nil
}

func (*emitRunner) Close() error { return nil }

var _ connectors.Runner = (*emitRunner)(nil)

// eventLogFields identifies a derived event in logs without exposing its content.
func eventLogFields(metadata map[string]string) []any {
	return []any{
		"event_id", metadata[eventMetadataPrefix+"id"],
		"parent_id", metadata[eventMetadataPrefix+"parentId"],
		"root_id", metadata[eventMetadataPrefix+"rootId"],
		"topic", metadata[eventMetadataPrefix+"topic"],
	}
}

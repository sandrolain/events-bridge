package bridge

import (
	"context"
	"fmt"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type emitRunner struct {
	bridge  *EventsBridge
	options *config.EmitOptions
	stage   string
	index   int
}

func (r *emitRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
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
	return nil
}

func (*emitRunner) Close() error { return nil }

var _ connectors.Runner = (*emitRunner)(nil)

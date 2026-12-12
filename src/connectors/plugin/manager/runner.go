package manager

import (
	"context"
	"fmt"

	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
	"github.com/sandrolain/events-bridge/src/message"
)

func (p *Plugin) Runner(ctx context.Context, id []byte, metadata map[string]string, data []byte) (*PluginMessage, error) {
	traceHeaders := message.W3CTraceHeaders(ctx)
	runRes, err := p.client.Runner(ctx, &proto.PluginMessage{
		Uuid:        id,
		Metadata:    metadata,
		Data:        data,
		Traceparent: traceHeaders["traceparent"],
		Tracestate:  traceHeaders["tracestate"],
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute command: %w", err)
	}

	return &PluginMessage{res: runRes}, nil
}

package manager

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &PluginMessage{}

type PluginMessage struct {
	res     *proto.PluginMessage
	client  proto.PluginServiceClient
	timeout time.Duration
}

func (m *PluginMessage) GetID() []byte {
	if m.res == nil {
		return nil
	}
	return []byte(m.res.Uuid)
}

func (m *PluginMessage) W3CTraceContext() map[string]string {
	if m == nil || m.res == nil {
		return nil
	}
	return map[string]string{"traceparent": m.res.Traceparent, "tracestate": m.res.Tracestate}
}

func (m *PluginMessage) GetMetadata() (map[string]string, error) {
	metadata := common.CopyMap(m.res.Metadata, nil)
	for key := range metadata {
		if strings.EqualFold(key, "traceparent") || strings.EqualFold(key, "tracestate") {
			delete(metadata, key)
		}
	}
	return metadata, nil
}

func (m *PluginMessage) GetData() ([]byte, error) {
	if m.res == nil {
		return nil, fmt.Errorf("message is nil")
	}
	return m.res.Data, nil
}

func (m *PluginMessage) Ack(d *message.ReplyData) error {
	if m == nil || m.client == nil {
		return fmt.Errorf("plugin client is not available for source message")
	}

	req := &proto.AckReq{Uuid: m.GetID()}
	if d != nil {
		req.Reply = &proto.ReplyData{
			Data:     d.Data,
			Metadata: common.CopyMap(d.Metadata, nil),
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	if _, err := m.client.Ack(ctx, req); err != nil {
		return fmt.Errorf("failed to ack plugin source message: %w", err)
	}
	return nil
}

func (m *PluginMessage) Nak() error {
	if m == nil || m.client == nil {
		return fmt.Errorf("plugin client is not available for source message")
	}

	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	if _, err := m.client.Nak(ctx, &proto.NakReq{Uuid: m.GetID()}); err != nil {
		return fmt.Errorf("failed to nak plugin source message: %w", err)
	}
	return nil
}

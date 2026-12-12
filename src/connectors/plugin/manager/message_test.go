package manager

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
	"github.com/sandrolain/events-bridge/src/internal/tracetest"
)

func TestPluginMessageW3CTraceContextCarrier(t *testing.T) {
	valid := &PluginMessage{res: &proto.PluginMessage{
		Traceparent: "00-11111111111111111111111111111111-2222222222222222-01",
		Tracestate:  "vendor=value",
		Metadata:    map[string]string{"baggage": "tenant=private"},
	}}
	malformed := &PluginMessage{res: &proto.PluginMessage{
		Traceparent: "malformed",
		Tracestate:  "bad state",
	}}
	tracetest.AssertCarrierRoundTrip(t, valid, malformed)
}

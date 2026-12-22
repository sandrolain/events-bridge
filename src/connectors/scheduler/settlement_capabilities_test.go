package main

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
)

func TestSchedulerSourceSettlementCapabilities(t *testing.T) {
	// Scheduled events are settled in process: ACK and NAK are supported, and no reply is possible.
	got := (&schedulerSource{}).SettlementCapabilities()
	if got != (connectors.SettlementCapabilities{Ack: true, Nak: true}) {
		t.Fatalf("SettlementCapabilities() = %+v, want ACK and NAK", got)
	}
}

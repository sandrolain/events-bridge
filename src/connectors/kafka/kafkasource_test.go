package main

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

const (
	testBrokerAddr = "localhost:9092"
)

func TestSourceSettlementCapabilities(t *testing.T) {
	got := (&KafkaSource{cfg: &SourceConfig{GroupID: "group"}}).SettlementCapabilities()
	if !got.Ack || got.Nak || got.Reply {
		t.Fatalf("SettlementCapabilities() = %+v, want ACK support only", got)
	}
}

func TestKafkaSourceNewSourceValidation(t *testing.T) {
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(map[string]any{"brokers": []string{}, "topic": "t", "partitions": 1, "replicationFactor": 1}, cfg); err == nil {
		t.Fatal("expected error when brokers list is empty")
	}
	if err := utils.ParseConfig(map[string]any{"brokers": []string{testBrokerAddr}, "topic": "", "partitions": 1, "replicationFactor": 1}, cfg); err == nil {
		t.Fatal("expected error when topic is empty")
	}
	if err := utils.ParseConfig(map[string]any{"brokers": []string{testBrokerAddr}, "topic": "t", "partitions": 0, "replicationFactor": 1}, cfg); err == nil {
		t.Fatal("expected error when partitions is zero")
	}
}

func TestKafkaSourceCloseWithoutStart(t *testing.T) {
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(map[string]any{"brokers": []string{testBrokerAddr}, "topic": "t", "partitions": 1, "replicationFactor": 1}, cfg); err != nil {
		t.Fatalf("unexpected error parsing config: %v", err)
	}
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
}

func TestKafkaSourceSettlementCapabilityModes(t *testing.T) {
	// Ack depends on groupId: only a consumer group commits offsets. Nak is not reported
	// even though a grouped source blocks commits on NAK. See the review notes on this behaviour.
	for _, tt := range []struct {
		name    string
		groupID string
	}{
		{name: "without consumer group", groupID: ""},
		{name: "with consumer group", groupID: "bridge"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source, err := NewSource(&SourceConfig{Topic: "events", GroupID: tt.groupID})
			if err != nil {
				t.Fatal(err)
			}
			if got := source.(connectors.SettlementCapabilitiesProvider).SettlementCapabilities(); got != (connectors.SettlementCapabilities{Ack: tt.groupID != ""}) {
				t.Fatalf("SettlementCapabilities() = %+v, want Ack only with a group", got)
			}
		})
	}
}

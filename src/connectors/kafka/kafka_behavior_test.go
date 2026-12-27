package main

import (
	"errors"
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/segmentio/kafka-go"
)

func TestKafkaMessageSettlementAndTraceBehavior(t *testing.T) {
	commitErr := errors.New("commit failed")
	commits := 0
	m := &KafkaMessage{msg: &kafka.Message{Key: []byte("key"), Value: []byte("body"), Topic: "events", Partition: 2, Offset: 9, Headers: []kafka.Header{{Key: "TraceParent", Value: []byte("00-01000000000000000000000000000001-0100000000000001-01")}}}, reader: &kafka.Reader{}, commit: func(got kafka.Message) error {
		commits++
		if got.Offset != 9 {
			t.Fatalf("committed offset %d", got.Offset)
		}
		return commitErr
	}}
	if got := string(m.GetID()); got != "key" {
		t.Fatalf("id %q", got)
	}
	if got, err := m.GetData(); err != nil || string(got) != "body" {
		t.Fatalf("data %q, %v", got, err)
	}
	md, err := m.GetMetadata()
	if err != nil || md["topic"] != "events" || md["partition"] != "2" || md["offset"] != "9" {
		t.Fatalf("metadata %#v, %v", md, err)
	}
	if got := m.W3CTraceContext()["traceparent"]; got == "" {
		t.Fatalf("trace context missing: %#v", m.W3CTraceContext())
	}
	if err := m.Ack(&message.Reply{}); !errors.Is(err, commitErr) {
		t.Fatalf("ack error %v", err)
	}
	if commits != 1 {
		t.Fatalf("commit called %d times", commits)
	}
	if err := m.Nak(); err != nil {
		t.Fatalf("nak: %v", err)
	}
	if err := (&KafkaMessage{msg: &kafka.Message{}}).Ack(nil); err != nil {
		t.Fatalf("ack without group: %v", err)
	}
}

func TestKafkaSourceAndRunnerValidationWithoutBroker(t *testing.T) {
	if _, err := NewSource(map[string]any{}); err == nil {
		t.Fatal("source accepted wrong config type")
	}
	if _, err := NewRunner(map[string]any{}); err == nil {
		t.Fatal("runner accepted wrong config type")
	}
	source, err := NewSource(&SourceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if source.(interface {
		SettlementCapabilities() connectors.SettlementCapabilities
	}).SettlementCapabilities().Ack {
		t.Fatal("source without group advertises ACK")
	}
	groupSource, err := NewSource(&SourceConfig{GroupID: "consumer"})
	if err != nil || !groupSource.(interface {
		SettlementCapabilities() connectors.SettlementCapabilities
	}).SettlementCapabilities().Ack {
		t.Fatalf("group ACK capability: %v", err)
	}
	if err := (&KafkaRunner{}).Close(); err != nil {
		t.Fatalf("zero runner close: %v", err)
	}
}

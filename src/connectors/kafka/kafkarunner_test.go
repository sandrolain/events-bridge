package main

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/creasty/defaults"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestKafkaRunnerNewRunnerValidation(t *testing.T) {
	cfg := new(RunnerConfig)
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

func TestKafkaRunnerCloseWithoutStart(t *testing.T) {
	// We cannot instantiate a real target without a broker due to ensureKafkaTopic; this test ensures Close on zero-value struct is safe.
	tgt := &KafkaRunner{}
	if err := tgt.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
}

func TestRunnerPublishTimeoutCoversBatchAndWrite(t *testing.T) {
	cfg := &RunnerConfig{}
	if err := defaults.Set(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.BatchTimeout != 10*time.Millisecond {
		t.Fatalf("default batchTimeout = %s", cfg.BatchTimeout)
	}
	cfg.BatchTimeout, cfg.WriteTimeout = 2*time.Second, 30*time.Second
	if got := cfg.publishTimeout(); got != 32*time.Second {
		t.Fatalf("publishTimeout = %s, want 32s", got)
	}
}

// kafkaRecordSource is a source message with fixed metadata for record tests.
type kafkaRecordSource struct {
	meta map[string]string
	data []byte
}

func (s *kafkaRecordSource) GetID() []byte                           { return []byte("record-id") }
func (s *kafkaRecordSource) GetMetadata() (map[string]string, error) { return s.meta, nil }
func (s *kafkaRecordSource) GetData() ([]byte, error)                { return s.data, nil }
func (s *kafkaRecordSource) Ack(*message.Reply) error                { return nil }
func (s *kafkaRecordSource) Nak() error                              { return nil }

func TestKafkaRecordOmitsCredentialHeaders(t *testing.T) {
	source := &kafkaRecordSource{
		meta: map[string]string{"Authorization": "Bearer caller-secret", "cookie": "session=caller-secret", "tenant": "north"},
		data: []byte("body"),
	}
	input := message.NewRunnerInput(message.NewRunnerMessage(source))
	input.AddMetadata("Proxy-Authorization", "Basic c2VjcmV0")

	record, err := kafkaRecord(context.Background(), input)
	if err != nil {
		t.Fatalf("kafkaRecord() error = %v", err)
	}
	if string(record.Value) != "body" || string(record.Key) != "record-id" {
		t.Fatalf("record key/value = %q/%q; want record-id/body", record.Key, record.Value)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if want := map[string]string{"tenant": "north"}; !reflect.DeepEqual(headers, want) {
		t.Fatalf("headers = %v; want %v", headers, want)
	}
}

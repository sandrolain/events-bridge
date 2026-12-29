package main

import (
	"testing"
	"time"

	"github.com/creasty/defaults"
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

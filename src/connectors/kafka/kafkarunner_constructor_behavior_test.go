package main

import (
	"context"
	"errors"
	"testing"
)

func TestKafkaRunnerRejectsInvalidConfigBeforeConnecting(t *testing.T) {
	if _, err := NewRunner(struct{}{}); err == nil {
		t.Fatal("NewRunner accepted an unexpected config type")
	}
	t.Run("empty brokers", func(t *testing.T) {
		if _, err := NewRunner(&RunnerConfig{Topic: "events"}); !errors.Is(err, errNoBrokers) {
			t.Fatalf("NewRunner error = %v, want %v", err, errNoBrokers)
		}
	})
}

func TestKafkaSourceRejectsEmptyBrokers(t *testing.T) {
	source, err := NewSource(&SourceConfig{Topic: "events"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Produce(context.Background(), 1); !errors.Is(err, errNoBrokers) {
		t.Fatalf("Produce error = %v, want %v", err, errNoBrokers)
	}
}

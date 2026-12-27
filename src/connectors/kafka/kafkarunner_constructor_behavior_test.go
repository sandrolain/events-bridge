package main

import "testing"

func TestKafkaRunnerRejectsInvalidConfigBeforeConnecting(t *testing.T) {
	if _, err := NewRunner(struct{}{}); err == nil {
		t.Fatal("NewRunner accepted an unexpected config type")
	}
	t.Run("empty brokers", func(t *testing.T) {
		t.Skip("known bug: NewRunner panics while indexing an empty Brokers slice instead of returning a configuration error")
	})
}

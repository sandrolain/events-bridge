package main

import (
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
)

func TestRunnerConfigOptionalQoSAndTopicKey(t *testing.T) {
	for _, qos := range []int{0, 1, 2} {
		cfg := &RunnerConfig{Address: "localhost:1883", Topic: "events", QoS: qos, Timeout: time.Second}
		if err := validator.New().Struct(cfg); err != nil {
			t.Errorf("qos %d without topicFromMetadataKey rejected: %v", qos, err)
		}
	}
	for _, qos := range []int{-1, 3} {
		cfg := &RunnerConfig{Address: "localhost:1883", Topic: "events", QoS: qos, Timeout: time.Second}
		if err := validator.New().Struct(cfg); err == nil {
			t.Errorf("qos %d accepted", qos)
		}
	}
}

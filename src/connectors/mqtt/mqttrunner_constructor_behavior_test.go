package main

import "testing"

func TestMQTTRunnerRejectsInvalidConfigBeforeConnecting(t *testing.T) {
	if _, err := NewRunner(struct{}{}); err == nil {
		t.Fatal("NewRunner accepted an unexpected config type")
	}
	if _, err := NewRunner(&RunnerConfig{Username: "test-user", Password: "file:/missing/mqtt-password"}); err == nil { // #nosec G101 -- intentionally missing test secret reference; no connection is attempted.
		t.Fatal("NewRunner accepted an unresolved password secret")
	}
}

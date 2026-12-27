package main

import "testing"

func TestFunctionRunnerRejectsInvalidConfigBeforeLoadingProvider(t *testing.T) {
	if _, err := NewRunner(struct{}{}); err == nil {
		t.Fatal("NewRunner accepted an unexpected config type")
	}
	if _, err := NewRunner(&RunnerConfig{}); err == nil {
		t.Fatal("NewRunner accepted missing runtime and source settings")
	}
}

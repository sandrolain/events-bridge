package main

import "testing"

func TestPostgresConstructorsRejectInvalidConfigWithoutConnecting(t *testing.T) {
	if _, err := NewService(struct{}{}); err == nil {
		t.Fatal("NewService accepted an unexpected config type")
	}
	if _, err := NewService(&ServiceConfig{Queries: map[string]QueryConfig{"bad name": {SQL: "SELECT 1"}}}); err == nil {
		t.Fatal("NewService accepted an invalid query name")
	}
	if _, err := NewRunner(struct{}{}); err == nil {
		t.Fatal("NewRunner accepted an unexpected config type")
	}
	if _, err := NewRunner(&RunnerConfig{Table: "invalid.name"}); err == nil {
		t.Fatal("NewRunner accepted an invalid table identifier")
	}
}

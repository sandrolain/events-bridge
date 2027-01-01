package main

import "testing"

func TestGitSourceConfigSettlementCapabilities(t *testing.T) {
	cfg := &SourceConfig{}
	if got, want := (&GitSource{cfg: cfg}).SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
		t.Fatalf("source capabilities = %+v, config = %+v", got, want)
	}
}

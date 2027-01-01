package main

import (
	"testing"
)

func TestCLISourceConfigSettlementCapabilities(t *testing.T) {
	cfg := &SourceConfig{}
	want := cfg.SettlementCapabilities()
	if got := (&CLISource{cfg: cfg}).SettlementCapabilities(); got != want {
		t.Fatalf("source capabilities = %+v, config = %+v", got, want)
	}
}

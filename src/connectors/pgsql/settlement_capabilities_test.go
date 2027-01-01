package main

import "testing"

func TestPGSQLSourceConfigSettlementCapabilities(t *testing.T) {
	cfg := &SourceConfig{}
	if got, want := (&PGSQLSource{cfg: cfg}).SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
		t.Fatalf("source capabilities = %+v, config = %+v", got, want)
	}
}

package main

import "testing"

func TestMongoSourceConfigSettlementCapabilities(t *testing.T) {
	cfg := &SourceConfig{}
	if got, want := (&MongoSource{cfg: cfg}).SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
		t.Fatalf("source capabilities = %+v, config = %+v", got, want)
	}
}

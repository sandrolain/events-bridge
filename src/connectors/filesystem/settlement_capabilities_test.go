package main

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
)

func TestFilesystemSourceSettlementCapabilitiesFromConfig(t *testing.T) {
	source, err := NewSource(&SourceConfig{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if got := source.(connectors.SettlementCapabilitiesProvider).SettlementCapabilities(); got != (connectors.SettlementCapabilities{}) {
		t.Fatalf("SettlementCapabilities() = %+v, want none", got)
	}
}

func TestFilesystemSourceConfigSettlementCapabilities(t *testing.T) {
	cfg := SourceConfig{}
	if got, want := (&FilesystemSource{cfg: cfg}).SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
		t.Fatalf("source capabilities = %+v, config = %+v", got, want)
	}
}

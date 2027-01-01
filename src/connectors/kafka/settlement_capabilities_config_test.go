package main

import "testing"

func TestKafkaSourceConfigSettlementCapabilities(t *testing.T) {
	for _, group := range []string{"", "workers"} {
		cfg := &SourceConfig{GroupID: group}
		if got, want := (&KafkaSource{cfg: cfg}).SettlementCapabilities(), cfg.SettlementCapabilities(); got != want {
			t.Fatalf("group %q: source capabilities = %+v, config = %+v", group, got, want)
		}
	}
}

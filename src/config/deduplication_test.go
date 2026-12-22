package config

import (
	"testing"
	"time"
)

func TestDeduplicationConfig(t *testing.T) {
	const base = "source: {type: nats}\nrunners: []\n"
	cfg, err := loadConfigContent(base+"deduplication: {}\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if d := cfg.Deduplication; d == nil || d.TTL != DefaultDeduplicationTTL || d.MaxKeys != DefaultDeduplicationMaxKeys {
		t.Fatalf("defaults = %+v", d)
	}
	cfg, err = loadConfigContent(base+"deduplication: {metadata: webhook-id, ttl: 1h, maxKeys: 5}\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if d := cfg.Deduplication; d.Metadata != "webhook-id" || d.TTL != time.Hour || d.MaxKeys != 5 {
		t.Fatalf("decoded = %+v", d)
	}
	for _, bad := range []string{"deduplication:\n", "Deduplication: null\n", "deduplication: {ttl: -1s}\n", "deduplication: {maxKeys: -1}\n", "deduplication: {unknown: 1}\n"} {
		if _, err := loadConfigContent(base+bad, "yaml"); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

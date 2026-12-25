package config

import (
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultDeduplicationTTL is how long a processed key is remembered when ttl is unset.
	DefaultDeduplicationTTL = 24 * time.Hour
	// DefaultDeduplicationMaxKeys bounds the remembered keys when maxKeys is unset.
	DefaultDeduplicationMaxKeys = 100000
)

// checkDeduplicationKey rejects a written but empty deduplication section, which would
// otherwise silently leave the feature off.
func checkDeduplicationKey(core map[string]any) error {
	for key, value := range core {
		var err error
		switch {
		case strings.EqualFold(key, "deduplication"):
			err = checkDeduplicationSection(value)
		case strings.EqualFold(key, "pipelines"):
			err = forEachRawPipelineSection(value, "deduplication", checkDeduplicationSection)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func checkDeduplicationSection(value any) error {
	if _, ok := value.(map[string]any); !ok {
		return fmt.Errorf("deduplication must be an object; use {} for the defaults")
	}
	return nil
}

// Normalize rejects negative values and applies the defaults for unset ones. It is nil-safe.
func (c *DeduplicationConfig) Normalize() error {
	if c == nil {
		return nil
	}
	if c.TTL < 0 || c.MaxKeys < 0 {
		return fmt.Errorf("deduplication.ttl and deduplication.maxKeys cannot be negative")
	}
	if c.TTL == 0 {
		c.TTL = DefaultDeduplicationTTL
	}
	if c.MaxKeys == 0 {
		c.MaxKeys = DefaultDeduplicationMaxKeys
	}
	return nil
}

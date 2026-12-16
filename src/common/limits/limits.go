// Package limits holds the size limits applied to messages where they enter the bridge and where
// they are decoded. The limits bound memory use for input that the bridge does not trust.
package limits

import "fmt"

const (
	// MaxDataBytes bounds the payload of one message.
	MaxDataBytes = 10 << 20
	// MaxMetadataEntries bounds the number of metadata keys of one message.
	MaxMetadataEntries = 1000
	// MaxMetadataKeyBytes bounds one metadata key.
	MaxMetadataKeyBytes = 1 << 10
	// MaxMetadataValueBytes bounds one metadata value.
	MaxMetadataValueBytes = 64 << 10
	// MaxMetadataBytes bounds the sum of all metadata keys and values of one message.
	MaxMetadataBytes = 1 << 20
)

// ValidateDataSize returns an error when a payload is larger than MaxDataBytes.
func ValidateDataSize(size int) error {
	if size > MaxDataBytes {
		return fmt.Errorf("message data is %d bytes, the limit is %d", size, MaxDataBytes)
	}
	return nil
}

// ValidateMetadata returns an error when metadata exceeds the entry, key, value or total limits.
func ValidateMetadata(meta map[string]string) error {
	if len(meta) > MaxMetadataEntries {
		return fmt.Errorf("message has %d metadata entries, the limit is %d", len(meta), MaxMetadataEntries)
	}
	total := 0
	for key, value := range meta {
		if len(key) > MaxMetadataKeyBytes {
			return fmt.Errorf("metadata key is %d bytes, the limit is %d", len(key), MaxMetadataKeyBytes)
		}
		if len(value) > MaxMetadataValueBytes {
			return fmt.Errorf("metadata value for %q is %d bytes, the limit is %d", key, len(value), MaxMetadataValueBytes)
		}
		total += len(key) + len(value)
	}
	if total > MaxMetadataBytes {
		return fmt.Errorf("metadata is %d bytes, the limit is %d", total, MaxMetadataBytes)
	}
	return nil
}

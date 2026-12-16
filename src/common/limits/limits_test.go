package limits

import (
	"strings"
	"testing"
)

func TestValidateDataSize(t *testing.T) {
	if err := ValidateDataSize(MaxDataBytes); err != nil {
		t.Fatalf("payload at the limit rejected: %v", err)
	}
	if err := ValidateDataSize(MaxDataBytes + 1); err == nil {
		t.Fatal("payload over the limit accepted")
	}
}

func TestValidateMetadata(t *testing.T) {
	if err := ValidateMetadata(map[string]string{"a": "b"}); err != nil {
		t.Fatalf("small metadata rejected: %v", err)
	}
	tooMany := make(map[string]string, MaxMetadataEntries+1)
	for i := 0; i <= MaxMetadataEntries; i++ {
		tooMany[strings.Repeat("k", 1)+string(rune('a'+i%26))+strings.Repeat("x", i)] = "v"
	}
	cases := map[string]map[string]string{
		"too many entries": tooMany,
		"long key":         {strings.Repeat("k", MaxMetadataKeyBytes+1): "v"},
		"long value":       {"k": strings.Repeat("v", MaxMetadataValueBytes+1)},
	}
	for name, meta := range cases {
		if err := ValidateMetadata(meta); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

package encdec

import (
	"testing"

	"github.com/fxamacker/cbor/v2"
)

func TestCBORDecodeRejectsTooManyMapPairs(t *testing.T) {
	big := make(map[string]any, cborMaxMapPairs+1)
	for i := 0; i <= cborMaxMapPairs; i++ {
		big[string(rune(0x4e00+i))] = i
	}
	data, err := cbor.Marshal(map[string]any{"data": "x", "metadata": big})
	if err != nil {
		t.Fatal(err)
	}
	dec := &CBORDecoder{metaKey: "metadata", dataKey: "data"}
	if _, err := dec.DecodeMessage(data); err == nil {
		t.Fatal("CBOR map with more pairs than the limit was decoded")
	}
}

func TestCBORDecodeAcceptsWithinLimits(t *testing.T) {
	data, err := cbor.Marshal(map[string]any{"data": "x", "metadata": map[string]any{"a": "b"}})
	if err != nil {
		t.Fatal(err)
	}
	dec := &CBORDecoder{metaKey: "metadata", dataKey: "data"}
	if _, err := dec.DecodeMessage(data); err != nil {
		t.Fatalf("valid CBOR rejected: %v", err)
	}
}

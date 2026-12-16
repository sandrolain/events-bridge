package encdec

import (
	"bytes"
	"testing"
)

const testDataString = "test data"

func TestEVBFDecoderRoundTrip(t *testing.T) {
	decoder := &EVBFDecoder{}
	msg := NewEncDecMessage(map[string]string{"id": "123"}, []byte(testDataString))
	encoded, err := decoder.EncodeMessage(msg)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decoder.DecodeMessage(encoded)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := decoded.GetMetadata()
	if err != nil || meta["id"] != "123" {
		t.Fatalf("metadata = %v, %v", meta, err)
	}
	data, err := decoded.GetData()
	if err != nil || !bytes.Equal(data, []byte(testDataString)) {
		t.Fatalf("data = %q, %v", data, err)
	}
}

func TestEVBFDecoderRejectsGenericEncode(t *testing.T) {
	if _, err := (&EVBFDecoder{}).Encode(map[string]string{}); err == nil {
		t.Fatal("expected generic encoding to be rejected")
	}
}

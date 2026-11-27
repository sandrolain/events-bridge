package main

import "testing"

func TestRecordDispositionIdempotency(t *testing.T) {
	id := []byte("record-disposition-test")
	if err := recordDisposition(id, false); err != nil {
		t.Fatalf("first NAK returned error: %v", err)
	}
	if err := recordDisposition(id, false); err != nil {
		t.Fatalf("repeated NAK returned error: %v", err)
	}
	if err := recordDisposition(id, true); err == nil {
		t.Fatal("conflicting ACK succeeded")
	}
}

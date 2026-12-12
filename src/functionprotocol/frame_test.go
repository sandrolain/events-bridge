package functionprotocol

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestFrameRoundTripPreservesRepeatedValuesAndBinaryBody(t *testing.T) {
	want := Frame{
		Envelope: Envelope{
			Type:      "request",
			Method:    "POST",
			Path:      "/run",
			Query:     map[string][]string{"tag": {"one", "two"}},
			Headers:   map[string][]string{"X-Trace": {"a", "b"}},
			RequestID: "request-1",
		},
		Body: []byte{0x00, 0x7f, 0x80, 0xff},
	}
	var buffer bytes.Buffer
	if err := WriteFrame(&buffer, want, Limits{}); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&buffer, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Envelope.Type != want.Envelope.Type || got.Envelope.Method != want.Envelope.Method || got.Envelope.Path != want.Envelope.Path || got.Envelope.RequestID != want.Envelope.RequestID {
		t.Fatalf("envelope = %+v, want request fields %+v", got.Envelope, want.Envelope)
	}
	if len(got.Envelope.Query["tag"]) != 2 || got.Envelope.Query["tag"][1] != "two" || len(got.Envelope.Headers["X-Trace"]) != 2 || got.Envelope.Headers["X-Trace"][1] != "b" {
		t.Fatalf("repeated query/header values were lost: %+v", got.Envelope)
	}
	if !bytes.Equal(got.Body, want.Body) {
		t.Fatalf("body = %v, want binary body %v", got.Body, want.Body)
	}
}

func TestReadFrameRejectsMalformedAndTrailingFrames(t *testing.T) {
	valid := encodedFrame(t, Frame{Envelope: Envelope{Type: "response", Status: 422}, Body: []byte("no")}, Limits{})
	tests := []struct {
		name string
		data []byte
	}{
		{name: "unsupported marker", data: append([]byte("BAD2"), valid[4:]...)},
		{name: "trailing bytes", data: append(append([]byte(nil), valid...), 0x01)},
		{name: "trailing JSON", data: encodeRawFrame(t, `{"version":1,"type":"response","bodyLength":0} {}`, nil)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := ReadFrame(bytes.NewReader(test.data), Limits{}); err == nil {
				t.Fatal("ReadFrame() accepted malformed frame")
			}
		})
	}
}

func TestReadFrameRejectsUnsupportedVersionAndMismatchedBodyLength(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{name: "unsupported version", data: encodeRawFrame(t, `{"version":2,"type":"request","bodyLength":0}`, nil)},
		{name: "body length mismatch", data: encodeRawFrame(t, `{"version":1,"type":"request","bodyLength":2}`, []byte{1})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := ReadFrame(bytes.NewReader(test.data), Limits{}); err == nil {
				t.Fatal("ReadFrame() accepted invalid version or body length")
			}
		})
	}
}

func TestReadAndWriteFrameEnforceEnvelopeAndBodyLimits(t *testing.T) {
	limits := Limits{MaxEnvelopeBytes: 64, MaxBodyBytes: 2, MaxTotalBytes: 74}
	for _, frame := range []Frame{
		{Envelope: Envelope{Type: "request", Path: string(bytes.Repeat([]byte("x"), 80))}},
		{Envelope: Envelope{Type: "request"}, Body: []byte("123")},
	} {
		var buffer bytes.Buffer
		if err := WriteFrame(&buffer, frame, limits); err == nil {
			t.Fatalf("WriteFrame() accepted oversized frame: %+v", frame)
		}
	}
	tooLarge := encodeRawFrame(t, `{"version":1,"type":"request","bodyLength":3}`, []byte("123"))
	if _, err := ReadFrame(bytes.NewReader(tooLarge), limits); err == nil {
		t.Fatal("ReadFrame() accepted oversized body")
	}
}

func encodedFrame(t *testing.T, frame Frame, limits Limits) []byte {
	t.Helper()
	var buffer bytes.Buffer
	if err := WriteFrame(&buffer, frame, limits); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func encodeRawFrame(t *testing.T, header string, body []byte) []byte {
	t.Helper()
	var buffer bytes.Buffer
	buffer.Write(marker[:])
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(header))) // #nosec G115 -- test envelope is a short fixed fixture.
	buffer.Write(length[:])
	buffer.WriteString(header)
	buffer.Write(body)
	return buffer.Bytes()
}

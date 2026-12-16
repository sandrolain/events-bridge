package evbf

import (
	"bytes"
	"testing"
)

func TestMessageRoundTripAndStream(t *testing.T) {
	first, err := EncodeMessage(map[string]string{"k": "v"}, []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := EncodeMessage(nil, []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	stream := bytes.NewReader(append(append([]byte(nil), first...), second...))
	meta, body, err := ReadMessage(stream)
	if err != nil || meta["k"] != "v" || string(body) != "one" {
		t.Fatalf("first message = %v %q %v", meta, body, err)
	}
	_, body, err = ReadMessage(stream)
	if err != nil || string(body) != "two" {
		t.Fatalf("second message = %q %v", body, err)
	}
	if _, _, err := ReadMessage(stream); err == nil {
		t.Fatal("expected EOF after the last message")
	}
}

func TestDecodeMessageRejectsTrailingData(t *testing.T) {
	valid, err := EncodeMessage(nil, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeMessage(append(append([]byte(nil), valid...), 0x00)); err == nil {
		t.Fatal("expected trailing data to be rejected")
	}
	if _, body, err := DecodeMessage(valid); err != nil || string(body) != "x" {
		t.Fatalf("DecodeMessage = %q %v", body, err)
	}
}

func TestReadMessageRejectsOtherFrameTypes(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, Frame{Envelope: Envelope{Type: "request"}}, Limits{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadMessage(&buf); err == nil {
		t.Fatal("expected a request frame to be rejected as a message")
	}
}

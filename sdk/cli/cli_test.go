package cli

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestMessageRoundTripAndStream(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteMessage(&buf, Message{Metadata: map[string]string{"k": "v"}, Data: []byte("hello\x00bytes")}); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}
	if err := WriteMessage(&buf, Message{Data: []byte("second")}); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}
	first, err := ReadMessage(&buf)
	if err != nil || first.Metadata["k"] != "v" || string(first.Data) != "hello\x00bytes" {
		t.Fatalf("first message = %+v, %v", first, err)
	}
	second, err := ReadMessage(&buf)
	if err != nil || string(second.Data) != "second" {
		t.Fatalf("second message = %+v, %v", second, err)
	}
	if _, err := ReadMessage(&buf); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF after the stream, got %v", err)
	}
}

func TestReadMessageRejectsGarbage(t *testing.T) {
	if _, err := ReadMessage(bytes.NewBufferString("not a frame")); err == nil {
		t.Fatal("expected a decode error")
	}
}

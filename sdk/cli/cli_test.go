package cli

import (
	"bytes"
	"testing"
)

func TestMessageRoundTrip(t *testing.T) {
	in := Message{Metadata: map[string]string{"k": "v"}, Data: []byte("hello\x00bytes")}
	var buf bytes.Buffer
	if err := WriteMessage(&buf, in); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}
	out, err := ReadMessage(&buf)
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if out.Metadata["k"] != "v" || string(out.Data) != string(in.Data) {
		t.Fatalf("round trip mismatch: %+v", out)
	}
}

func TestReadMessageRejectsInvalidJSON(t *testing.T) {
	if _, err := ReadMessage(bytes.NewBufferString("not json")); err == nil {
		t.Fatal("expected a decode error")
	}
}

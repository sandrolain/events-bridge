package evbf

import (
	"bytes"
	"errors"
	"fmt"
	"io"
)

// MessageType is the frame type of one event message: metadata plus data. A message is the
// encoding used by the CLI runner and source, and by WASM guests.
const MessageType = "message"

// EncodeMessage returns one complete message frame.
func EncodeMessage(metadata map[string]string, data []byte) ([]byte, error) {
	var buf bytes.Buffer
	if err := WriteMessage(&buf, metadata, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// WriteMessage writes one message frame to w.
func WriteMessage(w io.Writer, metadata map[string]string, data []byte) error {
	return WriteFrame(w, Frame{Envelope: Envelope{Type: MessageType, Metadata: metadata}, Body: data}, Limits{})
}

// ReadMessage reads the next message frame from r. It returns io.EOF when r has no more frames.
func ReadMessage(r io.Reader) (map[string]string, []byte, error) {
	frame, err := ReadFrame(r, Limits{})
	if err != nil {
		return nil, nil, err
	}
	if frame.Envelope.Type != MessageType {
		return nil, nil, fmt.Errorf("expected a message frame, got %q", frame.Envelope.Type)
	}
	return frame.Envelope.Metadata, frame.Body, nil
}

// DecodeMessage decodes a buffer that holds exactly one message frame.
func DecodeMessage(data []byte) (map[string]string, []byte, error) {
	reader := bytes.NewReader(data)
	metadata, body, err := ReadMessage(reader)
	if err != nil {
		return nil, nil, err
	}
	if reader.Len() != 0 {
		return nil, nil, errors.New("message buffer contains trailing data")
	}
	return metadata, body, nil
}

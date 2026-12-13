package functionprotocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

var marker = [4]byte{'E', 'B', 'F', '2'}

const Version = 1

type Envelope struct {
	Version    int                 `json:"version"`
	Type       string              `json:"type"`
	EventID    []byte              `json:"eventId,omitempty"`
	Metadata   map[string]string   `json:"metadata,omitempty"`
	Method     string              `json:"method,omitempty"`
	Path       string              `json:"path,omitempty"`
	Query      map[string][]string `json:"query,omitempty"`
	Headers    map[string][]string `json:"headers,omitempty"`
	RequestID  string              `json:"requestId,omitempty"`
	Status     int                 `json:"status,omitempty"`
	BodyLength uint64              `json:"bodyLength"`
}

type Frame struct {
	Envelope Envelope
	Body     []byte
}

type Limits struct {
	MaxEnvelopeBytes uint32
	MaxBodyBytes     uint64
	MaxTotalBytes    uint64
}

const (
	DefaultMaxEnvelopeBytes = uint32(1 << 20)
	DefaultMaxBodyBytes     = uint64(10 << 20)
	DefaultMaxTotalBytes    = uint64(11<<20 + 8)
	framePrefixBytes        = uint64(8)
)

func WriteFrame(writer io.Writer, frame Frame, limits Limits) error {
	limits = limits.withDefaults()
	if frame.Envelope.Type != "request" && frame.Envelope.Type != "response" {
		return fmt.Errorf("unsupported function frame type %q", frame.Envelope.Type)
	}
	if uint64(len(frame.Body)) > limits.MaxBodyBytes {
		return fmt.Errorf("function frame body exceeds %d bytes", limits.MaxBodyBytes)
	}
	frame.Envelope.Version = Version
	frame.Envelope.BodyLength = uint64(len(frame.Body))
	header, err := json.Marshal(frame.Envelope)
	if err != nil {
		return fmt.Errorf("encode function frame envelope: %w", err)
	}
	if len(header) == 0 || uint64(len(header)) > uint64(limits.MaxEnvelopeBytes) {
		return fmt.Errorf("function frame envelope exceeds %d bytes", limits.MaxEnvelopeBytes)
	}
	if !withinTotal(uint64(len(header)), uint64(len(frame.Body)), limits.MaxTotalBytes) {
		return fmt.Errorf("function frame exceeds %d total bytes", limits.MaxTotalBytes)
	}
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(header))) // #nosec G115 -- header length was bounded by uint32 MaxEnvelopeBytes.
	if err := writeAll(writer, marker[:]); err != nil {
		return err
	}
	if err := writeAll(writer, length[:]); err != nil {
		return err
	}
	if err := writeAll(writer, header); err != nil {
		return err
	}
	if err := writeAll(writer, frame.Body); err != nil {
		return err
	}
	return nil
}

func ReadFrame(reader io.Reader, limits Limits) (Frame, error) {
	limits = limits.withDefaults()
	var actualMarker [4]byte
	if _, err := io.ReadFull(reader, actualMarker[:]); err != nil {
		return Frame{}, fmt.Errorf("read function frame marker: %w", err)
	}
	if actualMarker != marker {
		return Frame{}, errors.New("unsupported function frame marker")
	}
	var length [4]byte
	if _, err := io.ReadFull(reader, length[:]); err != nil {
		return Frame{}, fmt.Errorf("read function frame envelope length: %w", err)
	}
	headerLength := binary.BigEndian.Uint32(length[:])
	if headerLength == 0 || headerLength > limits.MaxEnvelopeBytes || !withinTotal(uint64(headerLength), 0, limits.MaxTotalBytes) {
		return Frame{}, fmt.Errorf("function frame envelope length %d exceeds limits", headerLength)
	}
	header := make([]byte, int(headerLength))
	if _, err := io.ReadFull(reader, header); err != nil {
		return Frame{}, fmt.Errorf("read function frame envelope: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(header))
	decoder.DisallowUnknownFields()
	var envelope Envelope
	if err := decoder.Decode(&envelope); err != nil {
		return Frame{}, fmt.Errorf("decode function frame envelope: %w", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return Frame{}, errors.New("function frame envelope contains trailing JSON")
		}
		return Frame{}, fmt.Errorf("check function frame envelope end: %w", err)
	}
	if envelope.Version != Version {
		return Frame{}, fmt.Errorf("unsupported function frame version %d", envelope.Version)
	}
	if envelope.Type != "request" && envelope.Type != "response" {
		return Frame{}, fmt.Errorf("unsupported function frame type %q", envelope.Type)
	}
	if envelope.BodyLength > limits.MaxBodyBytes || envelope.BodyLength > uint64(^uint(0)>>1) || !withinTotal(uint64(headerLength), envelope.BodyLength, limits.MaxTotalBytes) {
		return Frame{}, fmt.Errorf("function frame body length %d exceeds limits", envelope.BodyLength)
	}
	body := make([]byte, int(envelope.BodyLength))
	if _, err := io.ReadFull(reader, body); err != nil {
		return Frame{}, fmt.Errorf("read function frame body: %w", err)
	}
	var trailing [1]byte
	if count, err := io.ReadFull(reader, trailing[:]); count > 0 {
		return Frame{}, errors.New("function frame contains trailing data")
	} else if !errors.Is(err, io.EOF) {
		return Frame{}, fmt.Errorf("check function frame end: %w", err)
	}
	return Frame{Envelope: envelope, Body: body}, nil
}

func withinTotal(headerLength, bodyLength, maxTotal uint64) bool {
	prefixAndHeader := framePrefixBytes + headerLength
	return prefixAndHeader <= maxTotal && bodyLength <= maxTotal-prefixAndHeader
}

func (l Limits) withDefaults() Limits {
	if l.MaxEnvelopeBytes == 0 {
		l.MaxEnvelopeBytes = DefaultMaxEnvelopeBytes
	}
	if l.MaxBodyBytes == 0 {
		l.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if l.MaxTotalBytes == 0 {
		l.MaxTotalBytes = DefaultMaxTotalBytes
	}
	return l
}

func writeAll(writer io.Writer, value []byte) error {
	for len(value) > 0 {
		written, err := writer.Write(value)
		if err != nil {
			return fmt.Errorf("write function frame: %w", err)
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		value = value[written:]
	}
	return nil
}

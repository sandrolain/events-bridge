package evbf

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// The envelope is a compact binary record. Every variable-length field is a uvarint length followed
// by its bytes; maps are a uvarint count followed by key and value pairs. Decoding checks every
// length against the remaining input, so a malformed envelope cannot allocate more than its size.

const (
	typeCodeRequest  byte = 1
	typeCodeResponse byte = 2
	typeCodeMessage  byte = 3
)

func typeCode(kind string) (byte, error) {
	switch kind {
	case "request":
		return typeCodeRequest, nil
	case "response":
		return typeCodeResponse, nil
	case "message":
		return typeCodeMessage, nil
	}
	return 0, fmt.Errorf("unsupported frame type %q", kind)
}

func typeName(code byte) (string, error) {
	switch code {
	case typeCodeRequest:
		return "request", nil
	case typeCodeResponse:
		return "response", nil
	case typeCodeMessage:
		return "message", nil
	}
	return "", fmt.Errorf("unsupported frame type code %d", code)
}

func appendBytes(dst, value []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendString(dst []byte, value string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendStringMap(dst []byte, values map[string]string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(values)))
	for key, value := range values {
		dst = appendString(dst, key)
		dst = appendString(dst, value)
	}
	return dst
}

func appendMultiMap(dst []byte, values map[string][]string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(values)))
	for key, list := range values {
		dst = appendString(dst, key)
		dst = binary.AppendUvarint(dst, uint64(len(list)))
		for _, value := range list {
			dst = appendString(dst, value)
		}
	}
	return dst
}

// encodeEnvelope writes the binary envelope. Version and BodyLength come from the caller.
func encodeEnvelope(envelope Envelope) ([]byte, error) {
	code, err := typeCode(envelope.Type)
	if err != nil {
		return nil, err
	}
	if envelope.Status < 0 || envelope.Status > math.MaxUint16 {
		return nil, fmt.Errorf("invalid status %d", envelope.Status)
	}
	if envelope.Version < 0 || envelope.Version > math.MaxUint8 {
		return nil, fmt.Errorf("invalid version %d", envelope.Version)
	}
	out := make([]byte, 0, 64)
	out = append(out, byte(envelope.Version), code)
	out = appendBytes(out, envelope.EventID)
	out = appendStringMap(out, envelope.Metadata)
	out = appendString(out, envelope.Method)
	out = appendString(out, envelope.Path)
	out = appendMultiMap(out, envelope.Query)
	out = appendMultiMap(out, envelope.Headers)
	out = appendString(out, envelope.RequestID)
	out = binary.AppendUvarint(out, uint64(envelope.Status))
	out = binary.AppendUvarint(out, envelope.BodyLength)
	return out, nil
}

// envelopeReader reads fields with bounds checks; the first error sticks.
type envelopeReader struct {
	data []byte
	err  error
}

func (r *envelopeReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	value, n := binary.Uvarint(r.data)
	if n <= 0 {
		r.err = errors.New("malformed envelope integer")
		return 0
	}
	r.data = r.data[n:]
	return value
}

func (r *envelopeReader) count(limit int) int {
	value := r.uvarint()
	// Each entry needs at least one byte, so a count larger than the remaining input is malformed.
	if r.err != nil {
		return 0
	}
	if limit < 0 || value > uint64(len(r.data)) || value > uint64(limit) || value > math.MaxInt {
		r.err = errors.New("malformed envelope count")
		return 0
	}
	return int(value)
}

func (r *envelopeReader) bytes() []byte {
	length := r.uvarint()
	if r.err != nil {
		return nil
	}
	if length > uint64(len(r.data)) {
		r.err = errors.New("malformed envelope field length")
		return nil
	}
	value := r.data[:length]
	r.data = r.data[length:]
	return value
}

func (r *envelopeReader) string() string { return string(r.bytes()) }

func (r *envelopeReader) stringMap() map[string]string {
	n := r.count(math.MaxInt32)
	if n == 0 || r.err != nil {
		return nil
	}
	values := make(map[string]string, n)
	for i := 0; i < n && r.err == nil; i++ {
		key := r.string()
		values[key] = r.string()
	}
	return values
}

func (r *envelopeReader) multiMap() map[string][]string {
	n := r.count(math.MaxInt32)
	if n == 0 || r.err != nil {
		return nil
	}
	values := make(map[string][]string, n)
	for i := 0; i < n && r.err == nil; i++ {
		key := r.string()
		m := r.count(math.MaxInt32)
		list := make([]string, 0, m)
		for j := 0; j < m && r.err == nil; j++ {
			list = append(list, r.string())
		}
		values[key] = list
	}
	return values
}

// decodeEnvelope reads one binary envelope and rejects trailing bytes.
func decodeEnvelope(data []byte) (Envelope, error) {
	if len(data) < 2 {
		return Envelope{}, errors.New("envelope is too short")
	}
	var envelope Envelope
	envelope.Version = int(data[0])
	kind, err := typeName(data[1])
	if err != nil {
		return Envelope{}, err
	}
	envelope.Type = kind
	r := envelopeReader{data: data[2:]}
	envelope.EventID = append([]byte(nil), r.bytes()...)
	envelope.Metadata = r.stringMap()
	envelope.Method = r.string()
	envelope.Path = r.string()
	envelope.Query = r.multiMap()
	envelope.Headers = r.multiMap()
	envelope.RequestID = r.string()
	status := r.uvarint()
	if status > math.MaxUint16 {
		if r.err == nil {
			r.err = errors.New("envelope status out of range")
		}
		status = 0
	}
	envelope.Status = int(status)
	envelope.BodyLength = r.uvarint()
	if r.err != nil {
		return Envelope{}, r.err
	}
	if len(r.data) != 0 {
		return Envelope{}, errors.New("envelope contains trailing bytes")
	}
	return envelope, nil
}

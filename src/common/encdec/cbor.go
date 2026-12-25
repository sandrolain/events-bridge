package encdec

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/destel/rill"
	"github.com/fxamacker/cbor/v2"
	"github.com/sandrolain/events-bridge/src/common/limits"
	"github.com/sandrolain/events-bridge/src/message"
)

// CBOR decoding limits. Tags are allowed, so tagged messages from existing producers still decode.
const (
	cborMaxArrayElements = 10000
	cborMaxMapPairs      = 1000
	cborMaxNestedLevels  = 50
)

// cborDecMode returns the decoder mode used for untrusted input: bounded containers and depth,
// no indefinite lengths, and duplicate map keys rejected.
func cborDecMode() (cbor.DecMode, error) {
	return cbor.DecOptions{
		DupMapKey:        cbor.DupMapKeyEnforcedAPF,
		IndefLength:      cbor.IndefLengthForbidden,
		MaxArrayElements: cborMaxArrayElements,
		MaxMapPairs:      cborMaxMapPairs,
		MaxNestedLevels:  cborMaxNestedLevels,
	}.DecMode()
}

var _ MessageDecoder = (*CBORDecoder)(nil)

type CBORDecoder struct {
	dataKey string
	metaKey string
}

func (e *CBORDecoder) Encode(d any) ([]byte, error) {
	return cbor.Marshal(d)
}

func (e *CBORDecoder) EncodeMessage(m message.MessageReader) ([]byte, error) {
	v, err := messageToMap(m, e.metaKey, e.dataKey)
	if err != nil {
		return nil, err
	}
	return cbor.Marshal(v)
}

func (e *CBORDecoder) DecodeMessage(data []byte) (message.SourceMessage, error) {
	if err := limits.ValidateDataSize(len(data)); err != nil {
		return nil, fmt.Errorf("input rejected: %w", err)
	}
	dm, err := cborDecMode()
	if err != nil {
		return nil, fmt.Errorf("failed to create CBOR decoder: %w", err)
	}
	var v map[string]any
	if err := dm.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	return mapToMessage(e, v, e.metaKey, e.dataKey)
}

func (e *CBORDecoder) DecodeStream(in io.Reader) <-chan rill.Try[message.SourceMessage] {
	res := make(chan rill.Try[message.SourceMessage])
	dm, modeErr := cborDecMode()

	go func() {
		defer close(res)
		defer func() {
			if value := recover(); value != nil {
				res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("panic while decoding CBOR stream: %T", value))
			}
		}()
		if modeErr != nil {
			res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("failed to create CBOR decoder: %w", modeErr))
			return
		}
		dec := dm.NewDecoder(in)
		for {
			var v map[string]any
			err := dec.Decode(&v)
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) {
					return
				}
				res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("error decoding stream: %w", err))
				return
			}
			msg, err := mapToMessage(e, v, e.metaKey, e.dataKey)
			if err != nil {
				res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("error mapping to message: %w", err))
				return
			}
			res <- rill.Wrap(msg, nil)
		}
	}()

	return res
}

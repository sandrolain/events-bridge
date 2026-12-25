package encdec

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/destel/rill"
	"github.com/sandrolain/events-bridge/sdk/evbf"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ MessageDecoder = (*EVBFDecoder)(nil)

// EVBFDecoder encodes messages as EVBF message frames: a compact binary envelope carrying the
// metadata, followed by the data. It is the format of the CLI runner and source and of WASM guests.
type EVBFDecoder struct{}

func (e *EVBFDecoder) Encode(any) ([]byte, error) {
	return nil, fmt.Errorf("EVBF encoder does not support generic encoding")
}

func (e *EVBFDecoder) EncodeMessage(msg message.MessageReader) ([]byte, error) {
	m, err := msg.GetMetadata()
	if err != nil {
		return nil, err
	}
	d, err := msg.GetData()
	if err != nil {
		return nil, err
	}
	return evbf.EncodeMessage(m, d)
}

func (e *EVBFDecoder) DecodeMessage(data []byte) (message.SourceMessage, error) {
	m, d, err := evbf.DecodeMessage(data)
	if err != nil {
		return nil, err
	}
	return NewEncDecMessage(m, d), nil
}

func (e *EVBFDecoder) DecodeStream(in io.Reader) <-chan rill.Try[message.SourceMessage] {
	res := make(chan rill.Try[message.SourceMessage])
	go func() {
		defer close(res)
		defer func() {
			if value := recover(); value != nil {
				res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("panic while decoding EVBF stream: %T", value))
			}
		}()
		for {
			m, d, err := evbf.ReadMessage(in)
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) {
					return
				}
				res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("error decoding stream: %w", err))
				return
			}
			res <- rill.Wrap[message.SourceMessage](NewEncDecMessage(m, d), nil)
		}
	}()
	return res
}

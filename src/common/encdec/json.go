package encdec

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/bytedance/sonic"
	"github.com/destel/rill"
	"github.com/sandrolain/events-bridge/src/common/limits"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ MessageDecoder = (*JSONDecoder)(nil)

type JSONDecoder struct {
	dataKey string
	metaKey string
}

func (e *JSONDecoder) Encode(d any) ([]byte, error) {
	return sonic.Marshal(d)
}

func (e *JSONDecoder) EncodeMessage(msg message.MessageReader) ([]byte, error) {
	v, err := messageToMap(msg, e.metaKey, e.dataKey)
	if err != nil {
		return nil, err
	}
	return sonic.Marshal(v)
}

func (e *JSONDecoder) DecodeMessage(in []byte) (message.SourceMessage, error) {
	if err := limits.ValidateDataSize(len(in)); err != nil {
		return nil, fmt.Errorf("input rejected: %w", err)
	}
	var v map[string]any
	if err := sonic.Unmarshal(in, &v); err != nil {
		return nil, err
	}
	return mapToMessage(e, v, e.metaKey, e.dataKey)
}

func (e *JSONDecoder) DecodeStream(in io.Reader) <-chan rill.Try[message.SourceMessage] {
	dec := sonic.ConfigDefault.NewDecoder(in)
	res := make(chan rill.Try[message.SourceMessage])

	go func() {
		defer close(res)
		defer func() {
			if value := recover(); value != nil {
				res <- rill.Wrap[message.SourceMessage](nil, fmt.Errorf("panic while decoding JSON stream: %T", value))
			}
		}()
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

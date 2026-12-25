package encdec

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

type panicReader struct{}

func (panicReader) Read([]byte) (int, error) { panic("reader panic") }

func TestDecodeStreamsReportReaderPanics(t *testing.T) {
	decoders := map[string]MessageDecoder{
		"json": &JSONDecoder{metaKey: "metadata", dataKey: "data"},
		"cbor": &CBORDecoder{metaKey: "metadata", dataKey: "data"},
		"evbf": &EVBFDecoder{},
	}
	for name, decoder := range decoders {
		t.Run(name, func(t *testing.T) {
			stream := decoder.DecodeStream(panicReader{})
			result, ok := <-stream
			require.True(t, ok)
			require.Error(t, result.Error)
			require.ErrorContains(t, result.Error, "panic while decoding")
			_, ok = <-stream
			require.False(t, ok)
		})
	}
}

var _ io.Reader = panicReader{}

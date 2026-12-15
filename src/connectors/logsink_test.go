package connectors

import (
	"bytes"
	"context"
	"io"
	"testing"
)

type bufferSink struct{ buffers map[string]*bytes.Buffer }

func (s *bufferSink) Writer(stream string) io.Writer {
	if s.buffers == nil {
		s.buffers = map[string]*bytes.Buffer{}
	}
	if s.buffers[stream] == nil {
		s.buffers[stream] = &bytes.Buffer{}
	}
	return s.buffers[stream]
}

func TestLogSinkFromContext(t *testing.T) {
	if LogSinkFromContext(context.Background()) != nil {
		t.Fatal("expected no sink without a value")
	}
	sink := &bufferSink{}
	ctx := WithLogSink(context.Background(), sink)
	got := LogSinkFromContext(ctx)
	if got == nil {
		t.Fatal("expected the sink from the context")
	}
	_, _ = io.WriteString(got.Writer("stdout"), "line")
	if sink.buffers["stdout"].String() != "line" {
		t.Fatalf("sink did not receive output: %q", sink.buffers["stdout"].String())
	}
}

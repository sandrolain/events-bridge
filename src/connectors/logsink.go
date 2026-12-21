package connectors

import (
	"context"
	"io"
)

// LogSink receives the output of a runner invocation, one writer per stream ("stdout" or "stderr").
// The bridge supplies it through the context, so runners do not depend on the dashboard.
type LogSink interface {
	Writer(stream string) io.Writer
}

type logSinkKey struct{}

// WithLogSink returns a context that carries sink for runner output.
func WithLogSink(ctx context.Context, sink LogSink) context.Context {
	return context.WithValue(ctx, logSinkKey{}, sink)
}

// LogSinkFromContext returns the sink for runner output, or nil when none is configured.
func LogSinkFromContext(ctx context.Context) LogSink {
	if ctx == nil {
		return nil
	}
	sink, ok := ctx.Value(logSinkKey{}).(LogSink)
	if !ok {
		return nil
	}
	return sink
}

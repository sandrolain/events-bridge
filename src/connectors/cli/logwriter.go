package main

import (
	"bytes"
	"log/slog"
)

// logWriter turns command output into debug log lines. It keeps at most logMaxBytes and
// logMaxLines and drops the rest, leaving a single marker line.
type logWriter struct {
	logger    *slog.Logger
	stream    string
	partial   []byte
	bytes     int
	lines     int
	truncated bool
}

func newLogWriter(logger *slog.Logger, stream string) *logWriter {
	return &logWriter{logger: logger, stream: stream}
}

func (w *logWriter) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if w.truncated {
			return n, nil
		}
		if w.bytes+len(p) > logMaxBytes {
			keep := logMaxBytes - w.bytes
			if keep > 0 {
				w.emit(p[:keep])
			}
			w.truncate()
			return n, nil
		}
		w.bytes += len(p)
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			w.partial = append(w.partial, p...)
			return n, nil
		}
		w.emit(append(w.partial, p[:i]...))
		w.partial = w.partial[:0]
		p = p[i+1:]
	}
	return n, nil
}

// emit logs one line, unless the line budget is spent.
func (w *logWriter) emit(line []byte) {
	if w.lines >= logMaxLines {
		w.truncate()
		return
	}
	w.lines++
	w.logger.Debug("CLI output", "type", w.stream, "line", string(line))
}

func (w *logWriter) truncate() {
	if w.truncated {
		return
	}
	w.truncated = true
	w.logger.Warn("CLI output truncated", "type", w.stream, "maxBytes", logMaxBytes, "maxLines", logMaxLines)
}

// Flush logs a trailing partial line without a newline. The runner calls it after the command ends.
func (w *logWriter) Flush() {
	if len(w.partial) > 0 && !w.truncated {
		w.emit(w.partial)
		w.partial = nil
	}
}

// Package logbound limits how much output one invocation may send to logs, log sinks or captures.
// Streams written through one Budget share its bytes and lines. Writes never fail, so a full
// log destination cannot stop the process that produces the output.
package logbound

import (
	"bytes"
	"fmt"
	"io"
	"sync"
)

const (
	// DefaultMaxBytes and DefaultMaxLines are the per-invocation log limits used by the function, CLI and Docker runners.
	DefaultMaxBytes = 64 << 10
	DefaultMaxLines = 1000
)

// Budget bounds the bytes and newline-terminated lines forwarded through the writers it creates.
// Output beyond either limit is dropped, and one marker line is written to the destination.
type Budget struct {
	mu         sync.Mutex
	maxBytes   int
	maxLines   int
	bytes      int
	lines      int
	truncated  bool
	onTruncate func()
}

// NewBudget returns a budget with the given limits. onTruncate, when not nil, runs once when the budget is spent.
func NewBudget(maxBytes, maxLines int, onTruncate func()) *Budget {
	return &Budget{maxBytes: maxBytes, maxLines: maxLines, onTruncate: onTruncate}
}

// Writer returns a writer that forwards to destination while the budget lasts.
func (b *Budget) Writer(destination io.Writer) io.Writer {
	return &budgetWriter{budget: b, destination: destination}
}

type budgetWriter struct {
	budget      *Budget
	destination io.Writer
}

func (w *budgetWriter) Write(p []byte) (int, error) {
	b := w.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.truncated {
		return len(p), nil
	}
	allowed := 0
	for allowed < len(p) && b.bytes < b.maxBytes && b.lines < b.maxLines {
		if p[allowed] == '\n' {
			b.lines++
		}
		b.bytes++
		allowed++
	}
	if allowed > 0 {
		// The Writer contract requires returning the consumed input; log output is best effort.
		//nolint:errcheck // A failed log destination must not fail the producer's write.
		_, _ = w.destination.Write(p[:allowed])
	}
	if allowed < len(p) {
		b.truncated = true
		//nolint:errcheck // The truncation marker is best effort, like the bounded log output.
		_, _ = fmt.Fprintf(w.destination, "\n[events-bridge: output truncated after %d bytes or %d lines]\n", b.maxBytes, b.maxLines)
		if b.onTruncate != nil {
			b.onTruncate()
		}
	}
	return len(p), nil
}

// LineLogger passes each complete line of a stream to emit, without its newline.
// Call Flush after the stream ends to emit a trailing line that has no newline.
type LineLogger struct {
	mu      sync.Mutex
	emit    func(line string)
	partial bytes.Buffer
}

// NewLineLogger returns a LineLogger that calls emit for each line.
func NewLineLogger(emit func(line string)) *LineLogger {
	return &LineLogger{emit: emit}
}

// Write splits p into lines and emits the complete ones.
func (l *LineLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(p)
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			l.partial.Write(p)
			break
		}
		l.partial.Write(p[:i])
		l.emitPartial()
		p = p[i+1:]
	}
	return n, nil
}

// Flush emits a trailing line that has no newline.
func (l *LineLogger) Flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.partial.Len() > 0 {
		l.emitPartial()
	}
}

func (l *LineLogger) emitPartial() {
	line := l.partial.String()
	l.partial.Reset()
	l.emit(line)
}

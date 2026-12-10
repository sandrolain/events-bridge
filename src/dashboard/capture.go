package dashboard

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"time"
)

type captureKey struct{}

type Capture struct {
	store     *Store
	runID     string
	queue     chan LogEvent
	done      chan struct{}
	mu        sync.Mutex
	err       error
	close     sync.Once
	writersMu sync.Mutex
	writers   []*CaptureWriter
}

func WithCapture(ctx context.Context, capture *Capture) context.Context {
	return context.WithValue(ctx, captureKey{}, capture)
}

func CaptureFromContext(ctx context.Context) *Capture {
	capture, ok := ctx.Value(captureKey{}).(*Capture)
	if !ok {
		return nil
	}
	return capture
}

func NewCapture(store *Store, runID string) *Capture {
	capture := &Capture{store: store, runID: runID, queue: make(chan LogEvent, 128), done: make(chan struct{})}
	go capture.persist()
	return capture
}

func (c *Capture) Writer(stream string) *CaptureWriter {
	writer := &CaptureWriter{capture: c, stream: stream}
	c.writersMu.Lock()
	c.writers = append(c.writers, writer)
	c.writersMu.Unlock()
	return writer
}

func (c *Capture) persist() {
	defer close(c.done)
	for event := range c.queue {
		if _, err := c.store.AppendLog(context.Background(), c.runID, event.Stream, redact(event.Data), event.At); err != nil {
			c.mu.Lock()
			c.err = err
			c.mu.Unlock()
		}
	}
}

func (c *Capture) Close() error {
	c.close.Do(func() {
		c.writersMu.Lock()
		for _, writer := range c.writers {
			writer.flush()
		}
		c.writersMu.Unlock()
		close(c.queue)
		<-c.done
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

type CaptureWriter struct {
	capture *Capture
	stream  string
	mu      sync.Mutex
	pending string
}

func (w *CaptureWriter) Write(data []byte) (int, error) {
	const maxPendingBytes = 64 << 10
	n := len(data)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending += string(data)
	for {
		newline := strings.IndexByte(w.pending, '\n')
		if newline < 0 && len(w.pending) <= maxPendingBytes {
			break
		}
		length := newline + 1
		if newline < 0 {
			length = maxPendingBytes
		}
		if !w.enqueue(redact(w.pending[:length])) {
			break
		}
		w.pending = w.pending[length:]
	}
	return n, nil
}

func (w *CaptureWriter) flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.pending != "" {
		_ = w.enqueue(redact(w.pending))
		w.pending = ""
	}
}

func (w *CaptureWriter) enqueue(data string) bool {
	event := LogEvent{At: time.Now().UTC(), Stream: w.stream, Data: data}
	select {
	case w.capture.queue <- event:
		return true
	default:
		w.capture.mu.Lock()
		w.capture.err = ErrCaptureBackpressure
		w.capture.mu.Unlock()
		return false
	}
}

var (
	ErrCaptureBackpressure = &captureError{"dashboard log capture queue is full; output dropped"}
	secretAssignment       = regexp.MustCompile(`(?i)(authorization\s*[:=]\s*(?:bearer\s+|basic\s+)?|\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|password|secret)\s*[:=]\s*["']?)([^\s,;"']+)`)
	urlCredentials         = regexp.MustCompile(`(?i)(://[^/@:\s]+:)[^/@\s]+@`)
	bearerToken            = regexp.MustCompile(`(?i)\b(bearer\s+)[a-z0-9._~+/-]+=*`)
	apiKeyValue            = regexp.MustCompile(`\b(?:sk|pk|ghp|github_pat|xox[baprs])-?[A-Za-z0-9_-]{12,}\b`)
)

type captureError struct{ text string }

func (e *captureError) Error() string { return e.text }

func redact(value string) string {
	value = urlCredentials.ReplaceAllString(value, "${1}[REDACTED]@")
	value = secretAssignment.ReplaceAllString(value, "$1[REDACTED]")
	value = bearerToken.ReplaceAllString(value, "${1}[REDACTED]")
	return apiKeyValue.ReplaceAllString(value, "[REDACTED]")
}

func Redact(value string) string { return redact(value) }

func (c *Capture) ErrorText() string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		return ""
	}
	return strings.TrimSpace(c.err.Error())
}

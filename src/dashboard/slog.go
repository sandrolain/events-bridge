package dashboard

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxSlogRecordBytes = 64 << 10
const slogRecordKind = "slog"

type SlogRecord struct {
	Kind          string         `json:"kind"`
	ComponentID   string         `json:"componentId"`
	ComponentType string         `json:"componentType"`
	RunID         string         `json:"runId,omitempty"`
	EventID       string         `json:"eventId,omitempty"`
	JobID         string         `json:"jobId,omitempty"`
	Attempt       int            `json:"attempt,omitempty"`
	Level         string         `json:"level"`
	Message       string         `json:"message"`
	Attributes    map[string]any `json:"attributes,omitempty"`
}

type SlogCapture struct {
	store         *Store
	pipeline      string
	componentID   string
	componentType string
	base          *slog.Logger
	queue         chan queuedSlogRecord
	done          chan struct{}
	mu            sync.Mutex
	boundEvents   map[string]string
	closed        bool
	dropped       uint64
}

type queuedSlogRecord struct {
	data    string
	stream  string
	eventID string
	runID   string
	at      time.Time
}

func bindSlogRecord(data, runID, jobID string) string {
	var record SlogRecord
	if json.Unmarshal([]byte(data), &record) != nil || record.Kind != slogRecordKind {
		return data
	}
	record.RunID = runID
	if record.JobID == "" {
		record.JobID = jobID
	}
	bound, err := json.Marshal(record)
	if err != nil {
		return data
	}
	return string(bound)
}

func NewSlogCapture(store *Store, componentID, componentType string, base *slog.Logger, pipeline ...string) *SlogCapture {
	if base == nil {
		base = slog.Default()
	}
	capture := &SlogCapture{
		store:         store,
		componentID:   componentID,
		componentType: componentType,
		base:          base,
		queue:         make(chan queuedSlogRecord, 128),
		done:          make(chan struct{}),
		boundEvents:   make(map[string]string),
	}
	if len(pipeline) > 0 {
		capture.pipeline = pipeline[0]
	}
	go capture.persist()
	return capture
}

func (c *SlogCapture) Logger() *slog.Logger {
	return slog.New(&captureHandler{base: c.base.Handler(), capture: c}).With(
		"component_id", c.componentID,
		"component_type", c.componentType,
	)
}

func (c *SlogCapture) LoggerForEvent(eventID string) *slog.Logger {
	return c.Logger().With("event_id", eventID, "job_id", c.componentID)
}

func (c *SlogCapture) BindEvent(ctx context.Context, eventID, runID string) error {
	if eventID == "" || runID == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.boundEvents[eventID] = runID
	return c.store.BindComponentEventLogs(ctx, c.componentID, eventID, runID)
}

func (c *SlogCapture) Close() {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		close(c.queue)
	}
	c.mu.Unlock()
	<-c.done
	c.mu.Lock()
	dropped := c.dropped
	c.mu.Unlock()
	if dropped > 0 {
		c.base.Warn("dashboard slog records were dropped", "component_id", c.componentID, "count", dropped)
	}
}

func (c *SlogCapture) persist() {
	defer close(c.done)
	for event := range c.queue {
		c.mu.Lock()
		runID := event.runID
		if runID == "" {
			runID = c.boundEvents[event.eventID]
		}
		c.mu.Unlock()
		var err error
		if runID != "" {
			data := bindSlogRecord(event.data, runID, c.componentID)
			_, err = c.store.AppendLog(context.Background(), runID, event.stream, data, event.at)
		} else {
			_, err = c.store.AppendPipelineComponentLog(context.Background(), c.pipeline, c.componentID, c.componentType, event.eventID, event.data, event.at)
			if err == nil && event.eventID != "" {
				c.mu.Lock()
				if runID = c.boundEvents[event.eventID]; runID != "" {
					err = c.store.BindComponentEventLogs(context.Background(), c.componentID, event.eventID, runID)
				}
				c.mu.Unlock()
			}
		}
		if err != nil {
			c.mu.Lock()
			c.dropped++
			c.mu.Unlock()
			c.base.Warn("could not persist dashboard slog record", "component_id", c.componentID, "error", err)
		}
	}
}

type captureHandler struct {
	base    slog.Handler
	capture *SlogCapture
	attrs   []slog.Attr
	group   string
}

type captureAttributes struct {
	values  map[string]any
	eventID string
	runID   string
	jobID   string
	stream  string
	attempt int
}

func collectCaptureAttributes(handlerAttrs []slog.Attr, record slog.Record, group string) captureAttributes {
	result := captureAttributes{values: make(map[string]any)}
	add := func(attr slog.Attr) {
		attr.Value = attr.Value.Resolve()
		key := attr.Key
		if group != "" {
			key = group + "." + key
		}
		value := slogValue(attr.Value)
		switch strings.ToLower(key) {
		case "event_id":
			if text, ok := value.(string); ok {
				result.eventID = text
			}
		case "run_id":
			if text, ok := value.(string); ok {
				result.runID = text
			}
		case "job_id":
			if text, ok := value.(string); ok {
				result.jobID = text
			}
		case "attempt":
			if n, ok := value.(int64); ok {
				result.attempt = int(n)
			} else if text, ok := value.(string); ok {
				if parsed, err := strconv.Atoi(text); err == nil {
					result.attempt = parsed
				}
			}
		case "stream":
			if text, ok := value.(string); ok {
				result.stream = text
			}
		}
		result.values[key] = safeSlogValue(key, value)
	}
	for _, attr := range handlerAttrs {
		add(attr)
	}
	record.Attrs(func(attr slog.Attr) bool { add(attr); return true })
	return result
}

func (h *captureHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func (h *captureHandler) Handle(ctx context.Context, record slog.Record) error {
	baseErr := h.base.Handle(ctx, record)
	fields := collectCaptureAttributes(h.attrs, record, h.group)
	cleanMessage := Redact(record.Message)
	if len(cleanMessage) > maxSlogRecordBytes/2 {
		cleanMessage = cleanMessage[:maxSlogRecordBytes/2]
	}
	structured := SlogRecord{
		Kind: slogRecordKind, ComponentID: h.capture.componentID, ComponentType: h.capture.componentType,
		RunID: fields.runID, EventID: fields.eventID, JobID: fields.jobID, Attempt: fields.attempt, Level: record.Level.String(),
		Message: cleanMessage, Attributes: fields.values,
	}
	data, err := json.Marshal(structured)
	if err != nil {
		return nil
	}
	if len(data) > maxSlogRecordBytes {
		structured.Attributes = nil
		structured.Message = "slog record exceeded the dashboard size limit"
		data, err = json.Marshal(structured)
		if err != nil {
			return nil
		}
	}
	if fields.stream == "" {
		fields.stream = "slog:" + h.capture.componentID
	}
	if fields.jobID != "" && fields.jobID != h.capture.componentID {
		fields.stream += ":" + fields.jobID
	}
	if fields.attempt > 0 {
		fields.stream += ":attempt-" + strconv.Itoa(fields.attempt)
	}
	event := queuedSlogRecord{data: string(data), stream: fields.stream, eventID: fields.eventID, runID: fields.runID, at: record.Time.UTC()}
	if event.at.IsZero() {
		event.at = time.Now().UTC()
	}
	h.capture.mu.Lock()
	defer h.capture.mu.Unlock()
	if h.capture.closed {
		h.capture.dropped++
		return nil
	}
	select {
	case h.capture.queue <- event:
	default:
		h.capture.dropped++
	}
	return baseErr
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	combined := append(append([]slog.Attr(nil), h.attrs...), attrs...)
	return &captureHandler{base: h.base.WithAttrs(attrs), capture: h.capture, attrs: combined, group: h.group}
}

func (h *captureHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	group := name
	if h.group != "" {
		group = h.group + "." + name
	}
	return &captureHandler{base: h.base.WithGroup(name), capture: h.capture, attrs: h.attrs, group: group}
}

func slogValue(value slog.Value) any {
	switch value.Kind() {
	case slog.KindBool:
		return value.Bool()
	case slog.KindDuration:
		return value.Duration().String()
	case slog.KindFloat64:
		return value.Float64()
	case slog.KindInt64:
		return value.Int64()
	case slog.KindString:
		return value.String()
	case slog.KindTime:
		return value.Time().UTC().Format(time.RFC3339Nano)
	case slog.KindUint64:
		return value.Uint64()
	case slog.KindGroup:
		group := make(map[string]any)
		for _, attr := range value.Group() {
			group[attr.Key] = safeSlogValue(attr.Key, slogValue(attr.Value.Resolve()))
		}
		return group
	default:
		return Redact(value.String())
	}
}

func safeSlogValue(key string, value any) any {
	key = strings.ToLower(key)
	if strings.Contains(key, "password") || strings.Contains(key, "secret") || strings.Contains(key, "token") || strings.Contains(key, "api_key") || strings.Contains(key, "apikey") || strings.Contains(key, "authorization") {
		return "[REDACTED]"
	}
	if text, ok := value.(string); ok {
		return Redact(text)
	}
	return value
}

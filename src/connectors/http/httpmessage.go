package main

import (
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &HTTPMessage{}

type HTTPMessage struct {
	request   *message.HTTPRequest
	trace     map[string]string
	deadline  time.Time
	startedAt time.Time
	done      chan message.ResponseStatus
	reply     chan *message.Reply
	metadata  map[string]string
	files     []message.SourceFile
	// sensitive names the request headers that carry configured credentials.
	sensitive []string
}

// SensitiveMetadataKeys returns the configured credential header names of this request.
func (m *HTTPMessage) SensitiveMetadataKeys() []string {
	return append([]string(nil), m.sensitive...)
}

func (m *HTTPMessage) GetHTTPRequest() *message.HTTPRequest {
	return m.request
}

func (m *HTTPMessage) GetRequestDeadline() (time.Time, bool) {
	return m.deadline, !m.deadline.IsZero()
}

func (m *HTTPMessage) GetRequestStartedAt() time.Time { return m.startedAt }

func (m *HTTPMessage) GetSourceFiles() []message.SourceFile { return m.files }

func (m *HTTPMessage) W3CTraceContext() map[string]string {
	return m.trace
}

func (m *HTTPMessage) GetID() []byte {
	return m.request.ID
}

func (m HTTPMessage) GetMetadata() (map[string]string, error) {
	// Return pre-validated metadata (already enriched with JWT claims if configured)
	return m.metadata, nil
}

func (m HTTPMessage) GetData() ([]byte, error) {
	return m.request.Body, nil
}

func (m *HTTPMessage) Ack(data *message.Reply) error {
	if data != nil {
		message.SendReply(m.reply, data)
	}
	message.SendResponseStatus(m.done, message.ResponseStatusAck)
	return nil
}

func (m *HTTPMessage) Nak() error {
	if !m.deadline.IsZero() && !time.Now().Before(m.deadline) {
		message.SendResponseStatus(m.done, message.ResponseStatusTimeout)
		return nil
	}
	message.SendResponseStatus(m.done, message.ResponseStatusNak)
	return nil
}

func (m *HTTPMessage) ReplyPreparationFailed(error) error {
	if !m.deadline.IsZero() && !time.Now().Before(m.deadline) {
		message.SendResponseStatus(m.done, message.ResponseStatusTimeout)
		return nil
	}
	message.SendResponseStatus(m.done, message.ResponseStatusError)
	return nil
}

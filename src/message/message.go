package message

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/workspace"
	"go.opentelemetry.io/otel/propagation"
)

type MessageReader interface {
	GetID() []byte
	GetMetadata() (map[string]string, error)
	GetData() ([]byte, error)
}

type SourceMessage interface {
	MessageReader
	Ack(data *Reply) error
	Nak() error
}

// HTTPRequestProvider is optionally implemented by sources that carry an
// HTTP request alongside the event payload.
type HTTPRequestProvider interface {
	GetHTTPRequest() *HTTPRequest
}

// RequestDeadlineProvider is optionally implemented by sources with a
// per-message deadline that starts before bridge queueing.
type RequestDeadlineProvider interface {
	GetRequestDeadline() (time.Time, bool)
}

// RequestStartTimeProvider is optionally implemented by sources to measure
// ingress-to-pipeline queueing without exposing a timestamp to runners.
type RequestStartTimeProvider interface {
	GetRequestStartedAt() time.Time
}

// ReplyPreparationFailureHandler is optionally implemented by sources that
// need a terminal response when reply data cannot be assembled.
type ReplyPreparationFailureHandler interface {
	ReplyPreparationFailed(error) error
}

// HTTPRequest is an owned snapshot of the HTTP fields exposed to a runner.
type HTTPRequest struct {
	Method  string
	Path    string
	Query   map[string][]string
	Headers map[string][]string
	Body    []byte
	ID      []byte
}

// Response is a transport-neutral explicit response produced by a runner. StatusCode uses HTTP
// meaning (200-599); each source maps it to its protocol, and sources without responses ignore it.
type Response struct {
	StatusCode int
	Headers    map[string][]string
	Body       []byte
}

// TraceContextProvider exposes W3C trace fields carried by the source transport.
// Implementations return only traceparent and tracestate when available.
type TraceContextProvider interface {
	W3CTraceContext() map[string]string
}

// W3CTraceHeaders injects only traceparent and tracestate from ctx.
func W3CTraceHeaders(ctx context.Context) map[string]string {
	carrier := propagation.MapCarrier{}
	(propagation.TraceContext{}).Inject(ctx, carrier)
	return TraceContextFrom(func(key string) (string, bool) {
		value := carrier.Get(key)
		return value, value != ""
	})
}

// SourceFile carries one validated file supplied with a source event.
type SourceFile struct {
	Path string
	Data []byte
}

// SourceFilesProvider is optionally implemented by sources that attach files.
type SourceFilesProvider interface {
	GetSourceFiles() []SourceFile
}

func NewRunnerMessage(original SourceMessage) *RunnerMessage {
	msg := &RunnerMessage{
		original: original,
	}
	if provider, ok := original.(HTTPRequestProvider); ok {
		msg.httpRequest = cloneHTTPRequest(provider.GetHTTPRequest())
	}
	if provider, ok := original.(RequestDeadlineProvider); ok {
		msg.requestDeadline, msg.hasRequestDeadline = provider.GetRequestDeadline()
	}
	if provider, ok := original.(RequestStartTimeProvider); ok {
		msg.requestStartedAt = provider.GetRequestStartedAt()
	}
	return msg
}

// NewDetachedRunnerMessage snapshots all runner-visible message state for background work.
func NewDetachedRunnerMessage(source *RunnerMessage) (*RunnerMessage, error) {
	if source == nil {
		return nil, fmt.Errorf("cannot snapshot nil message")
	}
	id := append([]byte(nil), source.GetID()...)
	sourceMeta, err := source.GetSourceMetadata()
	if err != nil {
		return nil, fmt.Errorf("snapshot source metadata: %w", err)
	}
	sourceData, err := source.GetSourceData()
	if err != nil {
		return nil, fmt.Errorf("snapshot source data: %w", err)
	}
	metadata, err := source.GetMetadata()
	if err != nil {
		return nil, fmt.Errorf("snapshot metadata: %w", err)
	}
	data, err := source.GetData()
	if err != nil {
		return nil, fmt.Errorf("snapshot data: %w", err)
	}
	copySource := &detachedSource{
		id:        id,
		metadata:  common.CopyMap(sourceMeta, nil),
		data:      append([]byte(nil), sourceData...),
		sensitive: sensitiveKeysOf(source.GetOriginal()),
	}
	job := NewRunnerMessage(copySource)
	job.metadata = common.CopyMap(metadata, nil)
	// Keep an empty payload non-nil: a nil payload falls back to the source data.
	if data != nil {
		job.data = append([]byte{}, data...)
	}
	job.httpRequest = source.GetHTTPRequest()
	job.httpResponse = source.GetResponse()
	if provider, ok := source.GetOriginal().(SourceFilesProvider); ok {
		files := provider.GetSourceFiles()
		copied := make([]SourceFile, len(files))
		for i, file := range files {
			copied[i] = SourceFile{Path: file.Path, Data: append([]byte(nil), file.Data...)}
		}
		copySource.files = copied
	}
	return job, nil
}

// NewFailureRecord builds a detached message holding the original source data and source
// metadata of a failed message, merged with the given metadata. Workspace, reply, HTTP request
// and HTTP response state are never copied, and neither are runner-made changes.
// Credential headers (see failureCredentialKeys and SensitiveMetadataProvider) are removed from
// both the record metadata and the record source metadata.
func NewFailureRecord(source *RunnerMessage, metadata map[string]string) (*RunnerMessage, error) {
	if source == nil {
		return nil, fmt.Errorf("cannot snapshot nil message")
	}
	sourceMeta, err := source.GetSourceMetadata()
	if err != nil {
		return nil, fmt.Errorf("snapshot source metadata: %w", err)
	}
	sourceData, err := source.GetSourceData()
	if err != nil {
		return nil, fmt.Errorf("snapshot source data: %w", err)
	}
	excluded := failureExcludedKeys(sensitiveKeysOf(source.GetOriginal()))
	sourceMeta = withoutKeys(sourceMeta, excluded)
	copySource := &detachedSource{
		id:       append([]byte(nil), source.GetID()...),
		metadata: common.CopyMap(sourceMeta, nil),
		data:     append([]byte(nil), sourceData...),
	}
	record := NewRunnerMessage(copySource)
	record.metadata = common.CopyMap(metadata, common.CopyMap(sourceMeta, nil))
	return record, nil
}

// SensitiveMetadataProvider is optionally implemented by source messages whose metadata carries
// credentials under names set by configuration, such as an API key header. The returned names
// are matched case-insensitively and removed from failure records.
type SensitiveMetadataProvider interface {
	SensitiveMetadataKeys() []string
}

// failureCredentialKeys are credential headers removed from failure records for every source.
var failureCredentialKeys = []string{"authorization", "proxy-authorization", "cookie"}

// CredentialMetadataKeys returns the lowercase names of the metadata keys that carry credentials:
// the common credential headers and the names configured on the source.
func (m *RunnerMessage) CredentialMetadataKeys() []string {
	return slices.Sorted(maps.Keys(failureExcludedKeys(sensitiveKeysOf(m.original))))
}

// MetadataWithoutCredentials returns a copy of the input metadata without the keys listed by
// CredentialMetadataKeys, compared case-insensitively. The input metadata is not changed.
func MetadataWithoutCredentials(input *RunnerInput) (map[string]string, error) {
	meta, err := input.GetMetadata()
	if err != nil {
		return nil, fmt.Errorf("get metadata: %w", err)
	}
	excluded := make(map[string]struct{})
	for _, key := range input.CredentialMetadataKeys() {
		excluded[strings.ToLower(key)] = struct{}{}
	}
	return withoutKeys(meta, excluded), nil
}

// sensitiveKeysOf returns the configured credential names of a source message, or nil.
func sensitiveKeysOf(original SourceMessage) []string {
	if provider, ok := original.(SensitiveMetadataProvider); ok {
		return provider.SensitiveMetadataKeys()
	}
	return nil
}

// failureExcludedKeys returns the lowercase names dropped from failure records.
func failureExcludedKeys(configured []string) map[string]struct{} {
	excluded := make(map[string]struct{}, len(failureCredentialKeys)+len(configured))
	for _, key := range failureCredentialKeys {
		excluded[key] = struct{}{}
	}
	for _, key := range configured {
		if name := strings.ToLower(strings.TrimSpace(key)); name != "" {
			excluded[name] = struct{}{}
		}
	}
	return excluded
}

// withoutKeys returns a copy of meta without the excluded keys, compared case-insensitively.
func withoutKeys(meta map[string]string, excluded map[string]struct{}) map[string]string {
	out := make(map[string]string, len(meta))
	for key, value := range meta {
		if _, drop := excluded[strings.ToLower(key)]; drop {
			continue
		}
		out[key] = value
	}
	return out
}

type detachedSource struct {
	id, data  []byte
	metadata  map[string]string
	files     []SourceFile
	sensitive []string
}

func (s *detachedSource) GetID() []byte { return append([]byte(nil), s.id...) }
func (s *detachedSource) GetMetadata() (map[string]string, error) {
	return common.CopyMap(s.metadata, nil), nil
}
func (s *detachedSource) SensitiveMetadataKeys() []string {
	return append([]string(nil), s.sensitive...)
}
func (s *detachedSource) GetData() ([]byte, error) { return append([]byte(nil), s.data...), nil }
func (*detachedSource) Ack(*Reply) error           { return nil }
func (*detachedSource) Nak() error                 { return nil }
func (s *detachedSource) GetSourceFiles() []SourceFile {
	out := make([]SourceFile, len(s.files))
	for i, f := range s.files {
		out[i] = SourceFile{Path: f.Path, Data: append([]byte(nil), f.Data...)}
	}
	return out
}

func cloneHTTPRequest(request *HTTPRequest) *HTTPRequest {
	if request == nil {
		return nil
	}
	clone := *request
	clone.Query = cloneStringSlices(request.Query)
	clone.Headers = cloneStringSlices(request.Headers)
	clone.Body = append([]byte(nil), request.Body...)
	clone.ID = append([]byte(nil), request.ID...)
	return &clone
}

func cloneHTTPResponse(response *Response) *Response {
	if response == nil {
		return nil
	}
	clone := *response
	clone.Headers = cloneStringSlices(response.Headers)
	clone.Body = append([]byte(nil), response.Body...)
	return &clone
}

func cloneStringSlices(values map[string][]string) map[string][]string {
	if values == nil {
		return nil
	}
	clone := make(map[string][]string, len(values))
	for key, list := range values {
		clone[key] = append([]string(nil), list...)
	}
	return clone
}

var _ SourceMessage = (*RunnerMessage)(nil)

type RunnerMessage struct {
	original           SourceMessage
	data               []byte
	metadata           map[string]string
	httpRequest        *HTTPRequest
	httpResponse       *Response
	metaMx             sync.Mutex
	dataMx             sync.Mutex
	routeMx            sync.RWMutex
	routeResolved      bool
	routeRunnerIndex   int
	routeParams        map[string]string
	workspaceMx        sync.Mutex
	workspace          *workspace.Workspace
	workspaceClose     sync.Once
	workspaceCloseErr  error
	traceMu            sync.RWMutex
	traceContext       context.Context
	traceEnd           func(string, error)
	traceCancel        context.CancelFunc
	requestDeadline    time.Time
	requestStartedAt   time.Time
	hasRequestDeadline bool
	traceFinishOnce    sync.Once
}

// SetRouteMatch stores the terminal runner selected for this message. A negative
// index records that no route matched while allowing ordinary runners to continue.
func (m *RunnerMessage) SetRouteMatch(index int, params map[string]string) {
	if m == nil {
		return
	}
	m.routeMx.Lock()
	m.routeResolved = true
	m.routeRunnerIndex = index
	m.routeParams = common.CopyMap(params, nil)
	m.routeMx.Unlock()
}

// GetRouteMatch returns the resolved terminal runner and captured path parameters.
func (m *RunnerMessage) GetRouteMatch() (int, bool, map[string]string) {
	if m == nil {
		return -1, false, nil
	}
	m.routeMx.RLock()
	defer m.routeMx.RUnlock()
	return m.routeRunnerIndex, m.routeResolved, common.CopyMap(m.routeParams, nil)
}

// SetTraceContext stores the per-message OpenTelemetry context independently
// from business metadata and IDs. It is safe to use while messages are shared.
func (m *RunnerMessage) SetTraceContext(ctx context.Context) {
	if m == nil {
		return
	}
	m.traceMu.Lock()
	m.traceContext = ctx
	m.traceMu.Unlock()
}

// TraceContext returns the stored context, or the supplied fallback when none
// has been attached to this message.
func (m *RunnerMessage) TraceContext(fallback context.Context) context.Context {
	if m == nil {
		return fallback
	}
	m.traceMu.RLock()
	ctx := m.traceContext
	m.traceMu.RUnlock()
	if ctx == nil {
		return fallback
	}
	return ctx
}

// ContextError reports cancellation of the source request context, when attached.
func (m *RunnerMessage) ContextError() error {
	if m == nil {
		return nil
	}
	return m.TraceContext(context.Background()).Err()
}

// SetTraceCompletion stores the pipeline span completion callback.
func (m *RunnerMessage) SetTraceCompletion(finish func(string, error)) {
	if m == nil {
		return
	}
	m.traceMu.Lock()
	m.traceEnd = finish
	m.traceMu.Unlock()
}

// SetTraceCancel releases a per-message context when the pipeline reaches a
// terminal outcome.
func (m *RunnerMessage) SetTraceCancel(cancel context.CancelFunc) {
	if m == nil {
		return
	}
	m.traceMu.Lock()
	m.traceCancel = cancel
	m.traceMu.Unlock()
}

// GetRequestDeadline returns the source deadline captured at message creation.
func (m *RunnerMessage) GetRequestDeadline() (time.Time, bool) {
	return m.requestDeadline, m.hasRequestDeadline
}

// GetRequestStartedAt returns the source ingress time captured at message creation.
func (m *RunnerMessage) GetRequestStartedAt() time.Time {
	return m.requestStartedAt
}

// FinishTrace ends the pipeline span once.
func (m *RunnerMessage) FinishTrace(outcome string, err error) {
	if m == nil {
		return
	}
	m.traceFinishOnce.Do(func() {
		m.traceMu.Lock()
		finish := m.traceEnd
		cancel := m.traceCancel
		m.traceCancel = nil
		m.traceMu.Unlock()
		if finish != nil {
			finish(outcome, err)
		}
		if cancel != nil {
			cancel()
		}
	})
}

type runnerInputMethods interface {
	GetID() []byte
	CredentialMetadataKeys() []string
	GetSourceMetadata() (map[string]string, error)
	GetMetadata() (map[string]string, error)
	GetSourceData() ([]byte, error)
	GetData() ([]byte, error)
	GetAllMetadata() (map[string]string, error)
	GetMetadataAndData() (map[string]string, []byte, error)
	SetFromSourceMessage(msg MessageReader) error
	AddMetadata(key string, value string)
	MergeMetadata(meta map[string]string)
	SetMetadata(meta map[string]string)
	SetData(data []byte)
	GetWorkspace() *workspace.Workspace
	GetHTTPRequest() *HTTPRequest
	SetResponse(response *Response)
	GetResponse() *Response
}

// RunnerInput exposes pipeline data and metadata without source settlement access.
type RunnerInput struct {
	runnerInputMethods
}

// NewRunnerInput creates a runner-facing view of a pipeline message.
func NewRunnerInput(msg *RunnerMessage) *RunnerInput {
	return &RunnerInput{runnerInputMethods: msg}
}

func (m *RunnerMessage) GetID() []byte {
	return m.original.GetID()
}

func (m *RunnerMessage) GetOriginal() SourceMessage {
	return m.original
}

func (m *RunnerMessage) SetFromSourceMessage(msg MessageReader) error {
	meta, err := msg.GetMetadata()
	if err != nil {
		return fmt.Errorf("failed to get source message metadata: %w", err)
	}
	data, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("failed to get source message data: %w", err)
	}
	m.MergeMetadata(meta)
	m.SetData(data)
	return nil
}

func (m *RunnerMessage) GetMetadataAndData() (map[string]string, []byte, error) {
	meta, err := m.GetMetadata()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get message metadata: %w", err)
	}
	data, err := m.GetData()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get message data: %w", err)
	}
	return meta, data, nil
}

func (m *RunnerMessage) MergeMetadata(meta map[string]string) {
	m.metaMx.Lock()
	defer m.metaMx.Unlock()
	if m.metadata == nil {
		m.loadMetadataForMutation()
	}
	if m.metadata == nil && m.original != nil {
		return
	}
	m.metadata = common.CopyMap(meta, m.metadata)
}

func (m *RunnerMessage) AddMetadata(key string, value string) {
	m.metaMx.Lock()
	defer m.metaMx.Unlock()
	if m.metadata == nil {
		m.loadMetadataForMutation()
	}
	if m.metadata == nil && m.original != nil {
		return
	}
	if m.metadata == nil {
		m.metadata = make(map[string]string)
	}
	m.metadata[key] = value
}

func (m *RunnerMessage) loadMetadataForMutation() {
	if m.original == nil {
		return
	}
	metadata, err := m.original.GetMetadata()
	if err == nil {
		m.metadata = common.CopyMap(metadata, nil)
	}
}

func (m *RunnerMessage) SetMetadata(meta map[string]string) {
	m.metaMx.Lock()
	defer m.metaMx.Unlock()
	m.metadata = common.CopyMap(meta, nil)
}

func (m *RunnerMessage) SetData(data []byte) {
	m.dataMx.Lock()
	defer m.dataMx.Unlock()
	m.data = data
}

// GetHTTPRequest returns a defensive copy of the HTTP request snapshot.
func (m *RunnerMessage) GetHTTPRequest() *HTTPRequest {
	return cloneHTTPRequest(m.httpRequest)
}

// SetResponse stores the explicit HTTP response produced by a runner.
func (m *RunnerMessage) SetResponse(response *Response) {
	m.dataMx.Lock()
	defer m.dataMx.Unlock()
	m.httpResponse = cloneHTTPResponse(response)
}

// GetResponse returns a defensive copy of the explicit HTTP response.
func (m *RunnerMessage) GetResponse() *Response {
	m.dataMx.Lock()
	defer m.dataMx.Unlock()
	return cloneHTTPResponse(m.httpResponse)
}

func (m *RunnerMessage) SetWorkspace(value *workspace.Workspace) {
	m.workspaceMx.Lock()
	defer m.workspaceMx.Unlock()
	m.workspace = value
}

func (m *RunnerMessage) GetWorkspace() *workspace.Workspace {
	m.workspaceMx.Lock()
	defer m.workspaceMx.Unlock()
	return m.workspace
}

func (m *RunnerMessage) CloseWorkspace() error {
	m.workspaceClose.Do(func() {
		if w := m.GetWorkspace(); w != nil {
			m.workspaceCloseErr = w.Close()
		}
	})
	return m.workspaceCloseErr
}

func (m *RunnerMessage) GetSourceMetadata() (map[string]string, error) {
	return m.original.GetMetadata()
}

func (m *RunnerMessage) GetMetadata() (map[string]string, error) {
	m.metaMx.Lock()
	defer m.metaMx.Unlock()
	if m.metadata != nil {
		return m.metadata, nil
	}
	return m.original.GetMetadata()
}

func (m *RunnerMessage) GetSourceData() ([]byte, error) {
	return m.original.GetData()
}

func (m *RunnerMessage) GetData() ([]byte, error) {
	m.dataMx.Lock()
	defer m.dataMx.Unlock()
	if m.data != nil {
		return m.data, nil
	}
	return m.original.GetData()
}

// ReplyStatusKey is the neutral reply status a runner sets as reply.status. It uses HTTP-like
// semantics (2xx success, 4xx client error, 5xx server error); each source maps it to its protocol.
const ReplyStatusKey = "status"

// ReplyStatus returns the neutral reply status from reply metadata, and whether one was set.
func ReplyStatus(replyMetadata map[string]string) (int, bool, error) {
	value, ok := replyMetadata[ReplyStatusKey]
	if !ok {
		return 0, false, nil
	}
	code, err := strconv.Atoi(value)
	if err != nil || code < 200 || code > 599 {
		return 0, true, fmt.Errorf("reply.status %q must be an integer from 200 to 599", value)
	}
	return code, true, nil
}

// ReplyMetadataPrefix marks metadata that a runner adds to a message to be sent back to its source.
const ReplyMetadataPrefix = "reply."

// ReplyMetadata returns the metadata a source may send back in its reply.
// Only keys with the ReplyMetadataPrefix that a runner added or changed are returned, without the prefix.
// Metadata that came with the source message is never replied, even when a client sent a matching key.
func (m *RunnerMessage) ReplyMetadata() (map[string]string, error) {
	original, err := m.original.GetMetadata()
	if err != nil {
		return nil, err
	}
	current, err := m.GetMetadata()
	if err != nil {
		return nil, err
	}
	var reply map[string]string
	for key, value := range current {
		name, ok := strings.CutPrefix(key, ReplyMetadataPrefix)
		if !ok || name == "" {
			continue
		}
		if originalValue, exists := original[key]; exists && originalValue == value {
			continue
		}
		if reply == nil {
			reply = make(map[string]string)
		}
		reply[name] = value
	}
	return reply, nil
}

func (m *RunnerMessage) GetAllMetadata() (map[string]string, error) {
	origMeta, err := m.original.GetMetadata()
	if err != nil {
		return nil, err
	}
	meta, err := m.GetMetadata()
	if err != nil {
		return nil, err
	}
	res := common.CopyMap(origMeta, nil)
	common.CopyMap(meta, res)
	return res, nil
}

func (m *RunnerMessage) Ack(d *Reply) error {
	err := m.original.Ack(d)
	return errors.Join(err, m.CloseWorkspace())
}

func (m *RunnerMessage) AckSource(reply bool) (result error) {
	defer func() { result = errors.Join(result, m.CloseWorkspace()) }()
	if reply {
		data, err := m.GetData()
		if err != nil {
			return fmt.Errorf("failed to get reply data: %w", err)
		}
		metadata, err := m.GetAllMetadata()
		if err != nil {
			return fmt.Errorf("failed to get reply metadata: %w", err)
		}
		return m.Ack(&Reply{
			Data:     data,
			Metadata: metadata,
			Response: m.GetResponse(),
		})
	}
	return m.Ack(nil)
}

func (m *RunnerMessage) Nak() error {
	err := m.original.Nak()
	return errors.Join(err, m.CloseWorkspace())
}

type ResponseStatus int

const (
	ResponseStatusNak ResponseStatus = iota
	ResponseStatusAck
	ResponseStatusError
	ResponseStatusTimeout
)

// Reply is the envelope a source receives when it settles a message. Metadata holds only the
// reply. keys added by runners, and Response holds an explicit response when a runner produced one.
type Reply struct {
	Data     []byte
	Metadata map[string]string
	Response *Response
}

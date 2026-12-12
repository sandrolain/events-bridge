package message

import (
	"context"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel/propagation"
	"sync"

	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/workspace"
)

type MessageReader interface {
	GetID() []byte
	GetMetadata() (map[string]string, error)
	GetData() ([]byte, error)
}

type SourceMessage interface {
	MessageReader
	Ack(data *ReplyData) error
	Nak() error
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
	result := make(map[string]string, 2)
	for _, key := range []string{"traceparent", "tracestate"} {
		if value := carrier.Get(key); value != "" {
			result[key] = value
		}
	}
	return result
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
	return &RunnerMessage{
		original: original,
	}
}

var _ SourceMessage = (*RunnerMessage)(nil)

type RunnerMessage struct {
	original          SourceMessage
	data              []byte
	metadata          map[string]string
	metaMx            sync.Mutex
	dataMx            sync.Mutex
	workspaceMx       sync.Mutex
	workspace         *workspace.Workspace
	workspaceClose    sync.Once
	workspaceCloseErr error
	traceMu           sync.RWMutex
	traceContext      context.Context
	traceEnd          func(string, error)
	traceFinishOnce   sync.Once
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

// SetTraceCompletion stores the pipeline span completion callback.
func (m *RunnerMessage) SetTraceCompletion(finish func(string, error)) {
	if m == nil {
		return
	}
	m.traceMu.Lock()
	m.traceEnd = finish
	m.traceMu.Unlock()
}

// FinishTrace ends the pipeline span once.
func (m *RunnerMessage) FinishTrace(outcome string, err error) {
	if m == nil {
		return
	}
	m.traceFinishOnce.Do(func() {
		m.traceMu.RLock()
		finish := m.traceEnd
		m.traceMu.RUnlock()
		if finish != nil {
			finish(outcome, err)
		}
	})
}

type runnerInputMethods interface {
	GetID() []byte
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
	m.metadata = common.CopyMap(meta, m.metadata)
}

func (m *RunnerMessage) AddMetadata(key string, value string) {
	m.metaMx.Lock()
	defer m.metaMx.Unlock()
	if m.metadata == nil {
		m.metadata = make(map[string]string)
	}
	m.metadata[key] = value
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

func (m *RunnerMessage) Ack(d *ReplyData) error {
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
		return m.Ack(&ReplyData{
			Data:     data,
			Metadata: metadata,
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
)

type ReplyData struct {
	Data     []byte
	Metadata map[string]string
}

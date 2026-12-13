package functionrelease

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/functionenv"
	"github.com/sandrolain/events-bridge/src/functionprocess"
	"github.com/sandrolain/events-bridge/src/functionprotocol"
)

type HTTPRequest struct {
	Method    string
	Path      string
	Query     map[string][]string
	Headers   map[string][]string
	RequestID string
}

type HTTPResponse struct {
	Status  int
	Headers map[string][]string
	Body    []byte
}

// InvocationRequest contains source-agnostic event data and optional HTTP fields.
type InvocationRequest struct {
	ID       []byte
	Data     []byte
	Metadata map[string]string
	HTTP     *HTTPRequest
}

// InvocationResponse contains the updated event and an optional HTTP reply.
type InvocationResponse struct {
	Data     []byte
	Metadata map[string]string
	HTTP     *HTTPResponse
}

type InvokeConfig struct {
	Timeout             time.Duration
	MaxDiagnosticsBytes int64
	ProtocolLimits      functionprotocol.Limits
	Environment         map[string]string
}

type Diagnostics struct {
	Stderr    string
	Truncated bool
}

func Invoke(ctx context.Context, release Release, request InvocationRequest, config InvokeConfig) (InvocationResponse, Diagnostics, error) {
	if config.Timeout <= 0 {
		config.Timeout = 30 * time.Second
	}
	if config.MaxDiagnosticsBytes <= 0 {
		config.MaxDiagnosticsBytes = 256 << 10
	}
	var stdin bytes.Buffer
	requestFrame := functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{
			Type:     "request",
			EventID:  append([]byte(nil), request.ID...),
			Metadata: cloneMetadata(request.Metadata),
		},
		Body: request.Data,
	}
	if request.HTTP != nil {
		requestFrame.Envelope.Method = request.HTTP.Method
		requestFrame.Envelope.Path = request.HTTP.Path
		requestFrame.Envelope.Query = cloneHeaders(request.HTTP.Query)
		requestFrame.Envelope.Headers = cloneHeaders(request.HTTP.Headers)
		requestFrame.Envelope.RequestID = request.HTTP.RequestID
	}
	if err := functionprotocol.WriteFrame(&stdin, requestFrame, config.ProtocolLimits); err != nil {
		return InvocationResponse{}, Diagnostics{}, fmt.Errorf("encode function request: %w", err)
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	command, args, err := commandFor(release)
	if err != nil {
		return InvocationResponse{}, Diagnostics{}, err
	}
	cmd := exec.CommandContext(timeoutCtx, command, args...) // #nosec G204 -- runtime selects a fixed executable mapping; no shell is used.
	cmd.Dir = release.Directory
	cmd.Env, err = functionenv.Build(config.Environment)
	if err != nil {
		return InvocationResponse{}, Diagnostics{}, err
	}
	cmd.Stdin = bytes.NewReader(stdin.Bytes())
	stdout := &limitedBuffer{limit: int64(totalOutputLimit(config.ProtocolLimits))} // #nosec G115 -- configured frame limit is platform-bounded.
	stderr := &limitedBuffer{limit: config.MaxDiagnosticsBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	functionprocess.Configure(cmd)
	runErr := cmd.Run()
	cleanupErr := functionprocess.Cleanup(cmd)
	if cleanupErr != nil {
		runErr = errors.Join(runErr, fmt.Errorf("stop function process group: %w", cleanupErr))
	}
	if runErr != nil {
		diagnostics := Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}
		if timeoutCtx.Err() != nil {
			return InvocationResponse{}, diagnostics, fmt.Errorf("function process exceeded its execution budget: %w", timeoutCtx.Err())
		}
		return InvocationResponse{}, diagnostics, fmt.Errorf("function process failed: %w", runErr)
	}
	if stdout.Truncated() {
		return InvocationResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, errors.New("function response exceeds the output limit")
	}
	responseFrame, err := functionprotocol.ReadFrame(bytes.NewReader(stdout.Bytes()), config.ProtocolLimits)
	if err != nil {
		return InvocationResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, fmt.Errorf("decode function response: %w", err)
	}
	if responseFrame.Envelope.Type != "response" {
		return InvocationResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, errors.New("function emitted a request frame instead of a response")
	}
	response := InvocationResponse{
		Data:     responseFrame.Body,
		Metadata: cloneMetadata(responseFrame.Envelope.Metadata),
	}
	if request.HTTP != nil {
		if responseFrame.Envelope.Status < 200 || responseFrame.Envelope.Status > 599 {
			return InvocationResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, fmt.Errorf("function emitted invalid HTTP status %d", responseFrame.Envelope.Status)
		}
		response.HTTP = &HTTPResponse{
			Status:  responseFrame.Envelope.Status,
			Headers: cloneHeaders(responseFrame.Envelope.Headers),
			Body:    append([]byte(nil), responseFrame.Body...),
		}
	} else if responseFrame.Envelope.Status != 0 || len(responseFrame.Envelope.Headers) > 0 {
		return InvocationResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, errors.New("function emitted HTTP response fields for a non-HTTP event")
	}
	return response, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, nil
}

func SmokeTest(ctx context.Context, release Release, config InvokeConfig) error {
	response, _, err := Invoke(ctx, release, InvocationRequest{HTTP: &HTTPRequest{Method: "GET", Path: "/.events-bridge-smoke", RequestID: "events-bridge-smoke"}}, config)
	if err != nil {
		return fmt.Errorf("function smoke invocation failed: %w", err)
	}
	if response.HTTP.Status >= 500 {
		return fmt.Errorf("function smoke invocation returned HTTP %d", response.HTTP.Status)
	}
	return nil
}

func commandFor(release Release) (string, []string, error) {
	switch release.Runtime {
	case "go":
		if filepath.IsAbs(release.Executable) || !filepath.IsLocal(release.Executable) {
			return "", nil, errors.New("go release executable must be a relative path")
		}
		return filepath.Join(release.Directory, release.Executable), nil, nil
	case "typescript":
		if release.Executable != runtimeNode || release.EntryPoint == "" || filepath.IsAbs(release.EntryPoint) || !filepath.IsLocal(release.EntryPoint) {
			return "", nil, errors.New("TypeScript release requires node and a relative entryPoint")
		}
		return runtimeNode, []string{filepath.Join(release.Directory, release.EntryPoint)}, nil
	default:
		return "", nil, fmt.Errorf("unsupported function runtime %q", release.Runtime)
	}
}

func totalOutputLimit(limits functionprotocol.Limits) uint64 {
	if limits.MaxTotalBytes > 0 {
		return limits.MaxTotalBytes
	}
	return functionprotocol.DefaultMaxTotalBytes
}

func cloneHeaders(headers map[string][]string) map[string][]string {
	if len(headers) == 0 {
		return nil
	}
	clone := make(map[string][]string, len(headers))
	for key, values := range headers {
		clone[key] = append([]string(nil), values...)
	}
	return clone
}

func cloneMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	clone := make(map[string]string, len(metadata))
	for key, value := range metadata {
		clone[key] = value
	}
	return clone
}

type limitedBuffer struct {
	mu        sync.Mutex
	limit     int64
	buffer    bytes.Buffer
	truncated bool
}

func (b *limitedBuffer) Write(value []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remaining := b.limit - int64(b.buffer.Len())
	if remaining > 0 {
		if int64(len(value)) > remaining {
			_, _ = b.buffer.Write(value[:remaining])
			b.truncated = true
		} else {
			_, _ = b.buffer.Write(value)
		}
	} else if len(value) > 0 {
		b.truncated = true
	}
	return len(value), nil
}

func (b *limitedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buffer.Bytes()...)
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func (b *limitedBuffer) Truncated() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.truncated
}

var _ io.Writer = (*limitedBuffer)(nil)

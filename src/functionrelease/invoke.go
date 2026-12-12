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
	Body      []byte
}

type HTTPResponse struct {
	Status  int
	Headers map[string][]string
	Body    []byte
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

func Invoke(ctx context.Context, release Release, request HTTPRequest, config InvokeConfig) (HTTPResponse, Diagnostics, error) {
	if config.Timeout <= 0 {
		config.Timeout = 30 * time.Second
	}
	if config.MaxDiagnosticsBytes <= 0 {
		config.MaxDiagnosticsBytes = 256 << 10
	}
	var stdin bytes.Buffer
	requestFrame := functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{
			Type:      "request",
			Method:    request.Method,
			Path:      request.Path,
			Query:     request.Query,
			Headers:   request.Headers,
			RequestID: request.RequestID,
		},
		Body: request.Body,
	}
	if err := functionprotocol.WriteFrame(&stdin, requestFrame, config.ProtocolLimits); err != nil {
		return HTTPResponse{}, Diagnostics{}, fmt.Errorf("encode function request: %w", err)
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	command, args, err := commandFor(release)
	if err != nil {
		return HTTPResponse{}, Diagnostics{}, err
	}
	cmd := exec.CommandContext(timeoutCtx, command, args...) // #nosec G204 -- runtime selects a fixed executable mapping; no shell is used.
	cmd.Dir = release.Directory
	cmd.Env, err = functionenv.Build(config.Environment)
	if err != nil {
		return HTTPResponse{}, Diagnostics{}, err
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
			return HTTPResponse{}, diagnostics, fmt.Errorf("function process exceeded its execution budget: %w", timeoutCtx.Err())
		}
		return HTTPResponse{}, diagnostics, fmt.Errorf("function process failed: %w", runErr)
	}
	if stdout.Truncated() {
		return HTTPResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, errors.New("function response exceeds the output limit")
	}
	responseFrame, err := functionprotocol.ReadFrame(bytes.NewReader(stdout.Bytes()), config.ProtocolLimits)
	if err != nil {
		return HTTPResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, fmt.Errorf("decode function response: %w", err)
	}
	if responseFrame.Envelope.Type != "response" {
		return HTTPResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, errors.New("function emitted a request frame instead of a response")
	}
	if responseFrame.Envelope.Status < 200 || responseFrame.Envelope.Status > 599 {
		return HTTPResponse{}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, fmt.Errorf("function emitted invalid HTTP status %d", responseFrame.Envelope.Status)
	}
	return HTTPResponse{
		Status:  responseFrame.Envelope.Status,
		Headers: cloneHeaders(responseFrame.Envelope.Headers),
		Body:    responseFrame.Body,
	}, Diagnostics{Stderr: stderr.String(), Truncated: stderr.Truncated()}, nil
}

func SmokeTest(ctx context.Context, release Release, config InvokeConfig) error {
	response, _, err := Invoke(ctx, release, HTTPRequest{Method: "GET", Path: "/.events-bridge-smoke", RequestID: "events-bridge-smoke"}, config)
	if err != nil {
		return fmt.Errorf("function smoke invocation failed: %w", err)
	}
	if response.Status >= 500 {
		return fmt.Errorf("function smoke invocation returned HTTP %d", response.Status)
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

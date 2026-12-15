package functionrelease

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/functionenv"
	"github.com/sandrolain/events-bridge/src/functionprocess"
	"github.com/sandrolain/events-bridge/src/functionprotocol"
)

// Log limits apply to stdout and stderr together for one invocation.
// Output beyond either limit is dropped and replaced by a single marker line.
const (
	LogMaxBytes = 64 << 10
	LogMaxLines = 1000

	// responseReadGrace bounds how long the response is read after the function process has ended.
	responseReadGrace = 5 * time.Second
)

// HTTPRequest carries the transport fields of an HTTP event.
type HTTPRequest struct {
	Method    string
	Path      string
	Query     map[string][]string
	Headers   map[string][]string
	RequestID string
}

// Response is the explicit HTTP response a function returns for an HTTP event.
type Response struct {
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
	HTTP     *Response
}

// LogWriters returns the destination for one stream ("stdout" or "stderr") of a function process.
// A nil LogWriters discards the function output.
type LogWriters func(stream string) io.Writer

type InvokeConfig struct {
	Timeout        time.Duration
	ProtocolLimits functionprotocol.Limits
	Environment    map[string]string
	Logs           LogWriters
	// Resources bounds the function process. Limits are applied right after the process starts.
	Resources functionprocess.Limits
}

// Invoke runs the function once. The response frame is read from file descriptor 3,
// so stdout and stderr stay free for logs.
func Invoke(ctx context.Context, release Release, request InvocationRequest, config InvokeConfig) (InvocationResponse, error) {
	if !functionprocess.ResponseFDSupported() {
		return InvocationResponse{}, errors.New("function responses use file descriptor 3, which this platform does not support")
	}
	if config.Timeout <= 0 {
		config.Timeout = 30 * time.Second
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
		return InvocationResponse{}, fmt.Errorf("encode function request: %w", err)
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	command, args, err := commandFor(release)
	if err != nil {
		return InvocationResponse{}, err
	}
	cmd := exec.CommandContext(timeoutCtx, command, args...) // #nosec G204 -- runtime selects a fixed executable mapping; no shell is used.
	cmd.Dir = release.Directory
	cmd.Env, err = functionenv.Build(config.Environment)
	if err != nil {
		return InvocationResponse{}, err
	}
	cmd.Stdin = bytes.NewReader(stdin.Bytes())
	budget := &logBudget{}
	if config.Logs != nil {
		cmd.Stdout = budget.writer(config.Logs("stdout"))
		cmd.Stderr = budget.writer(config.Logs("stderr"))
	}
	responseLimit := totalOutputLimit(config.ProtocolLimits)
	responseReader, responseWriter, err := os.Pipe()
	if err != nil {
		return InvocationResponse{}, fmt.Errorf("create function response pipe: %w", err)
	}
	defer func() { _ = responseReader.Close() }()
	cmd.ExtraFiles = []*os.File{responseWriter} // the function process sees this as file descriptor 3
	functionprocess.Configure(cmd)
	if err := cmd.Start(); err != nil {
		_ = responseWriter.Close()
		return InvocationResponse{}, fmt.Errorf("start function process: %w", err)
	}
	_ = responseWriter.Close() // only the function process writes the response now
	if config.Resources.Enabled() {
		if err := functionprocess.ApplyLimits(cmd.Process.Pid, config.Resources); err != nil {
			_ = functionprocess.Cleanup(cmd)
			_ = cmd.Wait()
			return InvocationResponse{}, fmt.Errorf("apply function resource limits: %w", err)
		}
	}

	type readResult struct {
		data []byte
		err  error
	}
	read := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(io.LimitReader(responseReader, int64(responseLimit)+1)) // #nosec G115 -- configured frame limit is platform-bounded.
		read <- readResult{data: data, err: readErr}
	}()
	runErr := cmd.Wait()
	cleanupErr := functionprocess.Cleanup(cmd)
	if cleanupErr != nil {
		runErr = errors.Join(runErr, fmt.Errorf("stop function process group: %w", cleanupErr))
	}
	// Once the process group is gone the pipe reaches EOF. The deadline only guards against a
	// descendant that detached from the group and still holds the descriptor.
	_ = responseReader.SetReadDeadline(time.Now().Add(responseReadGrace))
	result := <-read
	if runErr != nil {
		if timeoutCtx.Err() != nil {
			return InvocationResponse{}, fmt.Errorf("function process exceeded its execution budget: %w", timeoutCtx.Err())
		}
		return InvocationResponse{}, fmt.Errorf("function process failed: %w", runErr)
	}
	if result.err != nil {
		return InvocationResponse{}, fmt.Errorf("read function response: %w", result.err)
	}
	if uint64(len(result.data)) > responseLimit {
		return InvocationResponse{}, errors.New("function response exceeds the output limit")
	}
	responseFrame, err := functionprotocol.ReadFrame(bytes.NewReader(result.data), config.ProtocolLimits)
	if err != nil {
		return InvocationResponse{}, fmt.Errorf("decode function response: %w", err)
	}
	if responseFrame.Envelope.Type != "response" {
		return InvocationResponse{}, errors.New("function emitted a request frame instead of a response")
	}
	response := InvocationResponse{
		Data:     responseFrame.Body,
		Metadata: cloneMetadata(responseFrame.Envelope.Metadata),
	}
	if request.HTTP != nil {
		if responseFrame.Envelope.Status < 200 || responseFrame.Envelope.Status > 599 {
			return InvocationResponse{}, fmt.Errorf("function emitted invalid HTTP status %d", responseFrame.Envelope.Status)
		}
		response.HTTP = &Response{
			Status:  responseFrame.Envelope.Status,
			Headers: cloneHeaders(responseFrame.Envelope.Headers),
			Body:    append([]byte(nil), responseFrame.Body...),
		}
	} else if responseFrame.Envelope.Status != 0 || len(responseFrame.Envelope.Headers) > 0 {
		return InvocationResponse{}, errors.New("function emitted HTTP response fields for a non-HTTP event")
	}
	return response, nil
}

func SmokeTest(ctx context.Context, release Release, config InvokeConfig) error {
	response, err := Invoke(ctx, release, InvocationRequest{HTTP: &HTTPRequest{Method: "GET", Path: "/.events-bridge-smoke", RequestID: "events-bridge-smoke"}}, config)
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

// logBudget bounds the log output of one invocation across stdout and stderr.
type logBudget struct {
	mu        sync.Mutex
	bytes     int
	lines     int
	truncated bool
}

func (b *logBudget) writer(destination io.Writer) io.Writer {
	return &budgetWriter{budget: b, destination: destination}
}

type budgetWriter struct {
	budget      *logBudget
	destination io.Writer
}

// Write forwards as much of the chunk as the budget allows. The first dropped byte
// is followed by one marker line. Output is never reported as a write error, so the
// function process cannot be stopped by a full log sink.
func (w *budgetWriter) Write(p []byte) (int, error) {
	b := w.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.truncated {
		return len(p), nil
	}
	allowed := 0
	for allowed < len(p) && b.bytes < LogMaxBytes && b.lines < LogMaxLines {
		if p[allowed] == '\n' {
			b.lines++
		}
		b.bytes++
		allowed++
	}
	if allowed > 0 {
		_, _ = w.destination.Write(p[:allowed])
	}
	if allowed < len(p) {
		b.truncated = true
		_, _ = fmt.Fprintf(w.destination, "\n[events-bridge: function output truncated after %d bytes or %d lines]\n", LogMaxBytes, LogMaxLines)
	}
	return len(p), nil
}

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/valyala/fasthttp"
)

// Ensure HTTPRunner implements connectors.Runner
var _ connectors.Runner = (*HTTPRunner)(nil)

// HTTPRunnerConfig holds configuration for the HTTP runner.
// It mirrors the style of the HTTP source/runner configs.
type HTTPRunnerConfig struct {
	Method          string            `mapstructure:"method" default:"POST" validate:"required,oneof=GET POST PUT DELETE PATCH HEAD OPTIONS"`
	URL             string            `mapstructure:"url" validate:"required,url"`
	Headers         map[string]string `mapstructure:"headers"`
	Timeout         time.Duration     `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	TLS             tlsconfig.Config  `mapstructure:"tls"`
	FilePath        string            `mapstructure:"filePath"`
	ForwardMetadata []string          `mapstructure:"forwardMetadata"`
	// ForwardSensitiveMetadata allows credential metadata to be sent as request headers.
	ForwardSensitiveMetadata bool `mapstructure:"forwardSensitiveMetadata"`
	// MaxResponseBytes limits the response body in bytes, as received from the server.
	MaxResponseBytes int `mapstructure:"maxResponseBytes" default:"10485760" validate:"gt=0"`
}

// NewRunnerConfig returns a new HTTPRunnerConfig instance (exported for plugin loading conventions).
func NewRunnerConfig() any { //nolint:revive
	return new(HTTPRunnerConfig)
}

// NewRunner creates a new HTTP runner.
func NewRunner(anyCfg any) (connectors.Runner, error) { //nolint:revive
	cfg, ok := anyCfg.(*HTTPRunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	if cfg.Method == "" {
		cfg.Method = "POST"
	}
	// fasthttp treats a non-positive limit as unlimited.
	if cfg.MaxResponseBytes <= 0 {
		return nil, fmt.Errorf("maxResponseBytes must be greater than zero")
	}

	// Build TLS config if enabled
	tlsConfig, err := tlsconfig.BuildClientConfigIfEnabled(&cfg.TLS)
	if err != nil {
		return nil, err
	}

	client := &fasthttp.Client{
		ReadTimeout:                   cfg.Timeout,
		WriteTimeout:                  cfg.Timeout,
		NoDefaultUserAgentHeader:      true,
		DisableHeaderNamesNormalizing: true,
		DisablePathNormalizing:        true,
		TLSConfig:                     tlsConfig,
		MaxConnsPerHost:               100,
		MaxResponseBodySize:           cfg.MaxResponseBytes,
		Dial: (&fasthttp.TCPDialer{
			Concurrency: 4096,
		}).Dial,
	}

	return &HTTPRunner{
		cfg:    cfg,
		slog:   slog.Default().With("context", "HTTP Runner"),
		client: client,
	}, nil
}

// HTTPRunner implements a simple HTTP request transformation step.
// It sends the current message payload as the request body (for all methods) and, if successful,
// optionally overwrites the payload with the response body.
type HTTPRunner struct {
	cfg    *HTTPRunnerConfig
	slog   *slog.Logger
	client *fasthttp.Client
}

func (*HTTPRunner) TracePropagationSupported() bool { return true }

func (r *HTTPRunner) RequiresWorkspace() bool { return r.cfg.FilePath != "" }

func (r *HTTPRunner) RequiresNeutralWorkspace() bool { return r.cfg.FilePath != "" }

// Process executes the configured HTTP request.
func (r *HTTPRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	metadata, data, err := msg.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("error getting metadata and data: %w", err)
	}
	fileMode := r.cfg.FilePath != ""
	if fileMode {
		w := msg.GetWorkspace()
		if w == nil {
			return fmt.Errorf("HTTP file publication requires a workspace")
		}
		data, err = w.ReadFile(r.cfg.FilePath)
		if err != nil {
			return fmt.Errorf("read HTTP publication file %q: %w", r.cfg.FilePath, err)
		}
	}

	method := strings.ToUpper(r.cfg.Method)
	url := r.cfg.URL

	logger.Debug("executing HTTP runner request", "method", method, "bodysize", len(data))

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	res := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(res)

	req.Header.SetMethod(method)
	req.SetRequestURI(url)

	// Add custom headers from config first
	for k, v := range r.cfg.Headers {
		req.Header.Set(k, v)
	}

	// Forward message metadata as headers (like runner implementation)
	var excluded []string
	if !r.cfg.ForwardSensitiveMetadata {
		excluded = append(msg.CredentialMetadataKeys(), "set-cookie", "x-api-key")
	}
	for k, v := range metadata {
		if slices.ContainsFunc(excluded, func(name string) bool { return strings.EqualFold(name, k) }) {
			continue
		}
		if r.cfg.ForwardMetadata != nil && !slices.Contains(r.cfg.ForwardMetadata, k) {
			continue
		}
		req.Header.Add(k, v)
	}
	for k, v := range message.W3CTraceHeaders(ctx) {
		req.Header.Set(k, v)
	}

	// Set body (even for GET etc., mirroring runner behavior; caller controls method semantics)
	if len(data) > 0 || fileMode {
		req.SetBodyRaw(data)
	}

	deadline, hasDeadline := ctx.Deadline()
	if r.cfg.Timeout > 0 {
		timeoutDeadline := time.Now().Add(r.cfg.Timeout)
		if !hasDeadline || timeoutDeadline.Before(deadline) {
			deadline = timeoutDeadline
		}
		hasDeadline = true
	}
	if hasDeadline {
		err = r.client.DoDeadline(req, res, deadline)
	} else {
		err = r.client.Do(req, res)
	}
	// The response header is already parsed when the body exceeds the limit, so the status is known.
	if errors.Is(err, fasthttp.ErrBodyTooLarge) {
		err = fmt.Errorf("HTTP response body exceeds maxResponseBytes of %d bytes: %w", r.cfg.MaxResponseBytes, err)
	} else if err != nil {
		telemetry.RecordPublication(ctx, "unknown")
		return fmt.Errorf("error performing HTTP request: %w", err)
	}
	return r.handleResponse(ctx, msg, res, err)
}

// handleResponse records the publication outcome and applies the response to the message.
// bodyErr reports a response whose status was received but whose body was refused.
func (r *HTTPRunner) handleResponse(ctx context.Context, msg *message.RunnerInput, res *fasthttp.Response, bodyErr error) error {
	fileMode := r.cfg.FilePath != ""
	status := res.StatusCode()
	outcome := "succeeded"
	err := bodyErr
	if status > 299 { // treat non 2xx as failure (similar to runner)
		outcome = "failed"
		err = fmt.Errorf("non-2XX status code: %d", status)
		if bodyErr != nil {
			err = fmt.Errorf("%w: %w", err, bodyErr)
		}
	}
	telemetry.RecordPublication(ctx, outcome)
	if err != nil {
		if fileMode {
			msg.MergeMetadata(httpResponseMetadata(res, status))
		}
		return err
	}

	connectors.LoggerFromContext(ctx).Debug("HTTP runner request completed", "status", status, "resbodysize", len(res.Body()))

	// Merge response headers into metadata with a prefix to avoid overriding original metadata keys.
	// The response status is also exposed as http.status.
	msg.MergeMetadata(httpResponseMetadata(res, status))

	if !fileMode {
		bodyCopy := append([]byte(nil), res.Body()...) // copy to detach from fasthttp buffer
		msg.SetData(bodyCopy)
	}

	return nil
}

func httpResponseMetadata(res *fasthttp.Response, status int) map[string]string {
	metadata := make(map[string]string)
	for key, value := range res.Header.All() {
		metadata[strings.ToLower(string(key))] = string(value)
	}
	metadata["http.status"] = fmt.Sprintf("%d", status)
	return metadata
}

// Close releases underlying resources (currently no-op besides future extensibility).
func (r *HTTPRunner) Close() error { //nolint:revive
	r.slog.Info("closing http runner")
	return nil
}

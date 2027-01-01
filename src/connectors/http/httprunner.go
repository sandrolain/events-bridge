package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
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
	// RetryStatusCodes lists the response statuses worth retrying, as codes ("429") or ranges
	// ("500-599"). When set, every other failed status is permanent. When omitted, none is.
	RetryStatusCodes []string `mapstructure:"retryStatusCodes"`
}

// ValidateDecodedOptions validates runner-specific options after mapstructure decoding.
func (cfg *HTTPRunnerConfig) ValidateDecodedOptions(_ map[string]any) error {
	return cfg.validateRetryStatusCodes()
}

func (cfg *HTTPRunnerConfig) validateRetryStatusCodes() error {
	for _, entry := range cfg.RetryStatusCodes {
		start, end, valid := parseRetryStatusCode(entry)
		if !valid || start < 300 || end > 599 || start > end {
			return fmt.Errorf("invalid retryStatusCodes entry %q: expected a status code or range from 300 to 599", entry)
		}
	}
	return nil
}

// CheckHold refuses retry.maxElapsed when every status is retried, because a request that the
// destination always refuses would stop the pipeline for the whole period.
func (cfg *HTTPRunnerConfig) CheckHold() error {
	if cfg.RetryStatusCodes == nil {
		return errors.New("retryStatusCodes is required, so that refused requests are not retried for the whole period")
	}
	return nil
}

func parseRetryStatusCode(entry string) (int, int, bool) {
	parts := strings.Split(entry, "-")
	if len(parts) == 1 {
		code, err := strconv.Atoi(parts[0])
		return code, code, err == nil
	}
	if len(parts) != 2 {
		return 0, 0, false
	}
	start, startErr := strconv.Atoi(parts[0])
	end, endErr := strconv.Atoi(parts[1])
	return start, end, startErr == nil && endErr == nil
}

func (cfg *HTTPRunnerConfig) retriesStatus(status int) bool {
	for _, entry := range cfg.RetryStatusCodes {
		start, end, _ := parseRetryStatusCode(entry)
		if status >= start && status <= end {
			return true
		}
	}
	return false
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
	if err := cfg.validateRetryStatusCodes(); err != nil {
		return nil, err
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
		if r.cfg.RetryStatusCodes != nil && r.cfg.retriesStatus(status) {
			err = retryAfterFromResponse(err, res)
		} else if r.cfg.RetryStatusCodes != nil {
			err = message.Permanent(err)
		}
	} else if bodyErr != nil && r.cfg.RetryStatusCodes != nil {
		err = message.Permanent(bodyErr)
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

func retryAfterFromResponse(err error, res *fasthttp.Response) error {
	value := strings.TrimSpace(string(res.Header.Peek("Retry-After")))
	if value == "" {
		return err
	}
	if seconds, parseErr := strconv.ParseUint(value, 10, 64); parseErr == nil {
		maxSeconds := uint64((time.Duration(1<<63 - 1)) / time.Second)
		if seconds == 0 || seconds > maxSeconds {
			return err
		}
		return message.RetryAfter(err, time.Duration(seconds)*time.Second)
	}
	when, parseErr := http.ParseTime(value)
	if parseErr != nil {
		return err
	}
	delay := time.Until(when)
	if delay <= 0 {
		return err
	}
	return message.RetryAfter(err, delay)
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

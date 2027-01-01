package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	pathpkg "path"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/common/httppattern"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/valyala/fasthttp"
	"golang.org/x/net/http/httpguts"
	"golang.org/x/time/rate"
)

const (
	httpOutcomeClientError = "client_error"
	httpOutcomeShutdown    = "shutdown"
)

// SourceConfig defines the configuration for the HTTP source connector.
// It supports TLS, authentication, rate limiting, and request size limits.
type SourceConfig struct {
	// Address is the TCP address to listen on (e.g., "0.0.0.0:8080")
	Address string `mapstructure:"address" validate:"required"`

	// Method restricts accepted HTTP methods (optional, e.g., "POST")
	Method string `mapstructure:"method"`

	// Path restricts accepted URL paths (optional, e.g., "/webhook")
	Path string `mapstructure:"path"`

	// Routes admits requests matching one of the configured method/path rules.
	Routes []HTTPRouteConfig `mapstructure:"routes"`

	// Timeout is the maximum duration for request processing
	Timeout time.Duration `mapstructure:"timeout" default:"5s" validate:"required"`

	// TLS configuration
	TLS tlsconfig.Config `mapstructure:"tls"`

	// MaxBodyBytes limits the maximum request body size in bytes (default: 10MB)
	MaxBodyBytes int64 `mapstructure:"maxBodyBytes" default:"10485760" validate:"gt=0"`

	// RequestHeaders lists the request headers copied into the typed runner input.
	RequestHeaders []string `mapstructure:"requestHeaders"`

	// MaxHeaderBytes limits the request line and headers in bytes.
	MaxHeaderBytes int `mapstructure:"maxHeaderBytes" default:"65536" validate:"gt=0"`

	// MaxResponseBytes limits the combined response headers and body in bytes.
	MaxResponseBytes int64 `mapstructure:"maxResponseBytes" default:"10485760" validate:"gt=0"`

	// MaxConcurrentRequests limits requests admitted to the HTTP pipeline.
	MaxConcurrentRequests int `mapstructure:"maxConcurrentRequests" default:"128" validate:"gt=0"`

	// MaxConnections limits open connections, including idle ones. It is never lower than the
	// connections that MaxConcurrentRequests needs.
	MaxConnections int `mapstructure:"maxConnections" default:"1024" validate:"gt=0"`

	// ReadTimeout limits the time to receive a whole request.
	ReadTimeout time.Duration `mapstructure:"readTimeout" default:"30s" validate:"gt=0"`

	// WriteTimeout limits the time to send a response.
	WriteTimeout time.Duration `mapstructure:"writeTimeout" default:"30s" validate:"gt=0"`

	// IdleTimeout limits the wait for the next request on a kept-alive connection.
	IdleTimeout time.Duration `mapstructure:"idleTimeout" default:"60s" validate:"gt=0"`

	// AcceptMultipartFiles enables materializing multipart file parts in the event workspace.
	AcceptMultipartFiles bool `mapstructure:"acceptMultipartFiles" default:"false"`

	// Authentication configuration
	Auth AuthConfig `mapstructure:"auth"`

	// RateLimit configuration
	RateLimit RateLimitConfig `mapstructure:"rateLimit"`

	// JWT authentication configuration (optional)
	JWT *jwtauth.Config `mapstructure:"jwt" default:"{}"`

	// Signature verifies provider webhook signatures when configured.
	Signature *SignatureConfig `mapstructure:"signature"`
}

// HTTPRouteConfig defines one HTTP source admission rule.
type HTTPRouteConfig struct {
	Method string `mapstructure:"method"`
	Path   string `mapstructure:"path"`
}

// AuthConfig defines authentication settings for the HTTP source.
type AuthConfig struct {
	// Enabled determines if authentication is required
	Enabled bool `mapstructure:"enabled" default:"false"`

	// Type specifies the authentication method: "basic", "bearer", or "apikey"
	Type string `mapstructure:"type" validate:"required_if=Enabled true,omitempty,oneof=basic bearer apikey"`

	// Tokens is a list of valid tokens (for bearer or apikey auth)
	Tokens []string `mapstructure:"tokens" validate:"required_if=Type bearer,required_if=Type apikey,omitempty,min=1"`

	// Username for basic authentication
	Username string `mapstructure:"username" validate:"required_if=Type basic,omitempty"`

	// Password for basic authentication
	Password string `mapstructure:"password" validate:"required_if=Type basic,omitempty"` //nolint:gosec // user-configured credential field

	// HeaderName is the custom header name for apikey authentication (default: "X-API-Key")
	HeaderName string `mapstructure:"headerName" default:"X-API-Key"`
}

// IsEnabled reports whether authentication is required.
func (c *AuthConfig) IsEnabled() bool {
	return c.Enabled
}

// RateLimitConfig defines rate limiting settings.
type RateLimitConfig struct {
	// Enabled determines if rate limiting is active
	Enabled bool `mapstructure:"enabled" default:"true"`

	// RequestsPerSecond limits the rate of requests (default: 100)
	RequestsPerSecond float64 `mapstructure:"requestsPerSecond" default:"100" validate:"gt=0"`

	// Burst allows bursts of requests up to this size (default: 10)
	Burst int `mapstructure:"burst" default:"10" validate:"gt=0"`
}

// CheckHold refuses retry.maxElapsed because a caller waits for the result.
func (*SourceConfig) CheckHold() error { return connectors.ErrCallerWaiting }

func NewSourceConfig() any {
	return new(SourceConfig)
}

// NewSource creates a new HTTP source connector from the provided configuration.
func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := resolveHTTPAuth(&cfg.Auth); err != nil {
		return nil, err
	}
	if cfg.MaxBodyBytes <= 0 || cfg.MaxBodyBytes > int64(^uint(0)>>1) {
		return nil, fmt.Errorf("maxBodyBytes must be between 1 and %d", int64(^uint(0)>>1))
	}
	if cfg.MaxHeaderBytes <= 0 || cfg.MaxResponseBytes <= 0 {
		return nil, fmt.Errorf("maxHeaderBytes and maxResponseBytes must be greater than zero")
	}
	if cfg.MaxConcurrentRequests <= 0 || cfg.MaxConcurrentRequests == int(^uint(0)>>1) {
		return nil, fmt.Errorf("maxConcurrentRequests must be a positive value below %d", int(^uint(0)>>1))
	}
	pathMatcher, allowedMethods, err := compileHTTPAdmission(cfg)
	if err != nil {
		return nil, err
	}
	signatureVerifier, err := newSignatureVerifier(cfg.Signature)
	if err != nil {
		return nil, fmt.Errorf("invalid signature configuration: %w", err)
	}
	for _, name := range cfg.RequestHeaders {
		if !httpguts.ValidHeaderFieldName(strings.TrimSpace(name)) {
			return nil, fmt.Errorf("invalid request header name %q", name)
		}
	}

	var limiter *rate.Limiter
	if cfg.RateLimit.Enabled {
		limiter = rate.NewLimiter(rate.Limit(cfg.RateLimit.RequestsPerSecond), cfg.RateLimit.Burst)
	}

	logger := slog.Default().With("context", "HTTP Source")

	// Initialize JWT authenticator if enabled
	jwtAuth, err := jwtauth.NewAuthenticator(cfg.JWT, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create JWT authenticator: %w", err)
	}

	return &HTTPSource{
		cfg:            cfg,
		slog:           logger,
		limiter:        limiter,
		jwtAuth:        jwtAuth,
		pathMatcher:    pathMatcher,
		allowedMethods: allowedMethods,
		signature:      signatureVerifier,
	}, nil
}

func resolveHTTPAuth(auth *AuthConfig) error {
	if !auth.Enabled {
		return nil
	}
	resolveField := func(field string, value *string) error {
		// Literal values are kept byte for byte: Resolve would trim their spaces.
		if !strings.HasPrefix(*value, "env:") && !strings.HasPrefix(*value, "file:") {
			return nil
		}
		resolved, err := secrets.Resolve(*value)
		if err != nil {
			return fmt.Errorf("failed to resolve auth.%s: %w", field, err)
		}
		if strings.TrimSpace(resolved) == "" {
			return fmt.Errorf("auth.%s resolved to an empty value", field)
		}
		*value = resolved
		return nil
	}
	if err := resolveField("username", &auth.Username); err != nil {
		return err
	}
	if err := resolveField("password", &auth.Password); err != nil {
		return err
	}
	for i := range auth.Tokens {
		if err := resolveField(fmt.Sprintf("tokens[%d]", i), &auth.Tokens[i]); err != nil {
			return err
		}
	}
	return nil
}

func compileHTTPAdmission(cfg *SourceConfig) (*httppattern.Matcher, map[string][]string, error) {
	if len(cfg.Routes) == 0 {
		return nil, nil, nil
	}
	if cfg.Method != "" || cfg.Path != "" {
		return nil, nil, fmt.Errorf("routes cannot be combined with legacy method or path options")
	}

	methodsByPath := make(map[string]map[string]struct{})
	seen := make(map[string]struct{}, len(cfg.Routes))
	patterns := make([]string, 0, len(cfg.Routes))
	for i, route := range cfg.Routes {
		if route.Method == "" || !httpguts.ValidHeaderFieldName(route.Method) {
			return nil, nil, fmt.Errorf("routes[%d].method must be a valid HTTP method token", i)
		}
		if route.Path == "" || !strings.HasPrefix(route.Path, "/") || strings.ContainsAny(route.Path, "?#") {
			return nil, nil, fmt.Errorf("routes[%d].path must be an absolute path pattern without query or fragment", i)
		}
		key := route.Method + "\x00" + route.Path
		if _, exists := seen[key]; exists {
			return nil, nil, fmt.Errorf("duplicate HTTP source route %s %s", route.Method, route.Path)
		}
		seen[key] = struct{}{}
		if _, exists := methodsByPath[route.Path]; !exists {
			methodsByPath[route.Path] = make(map[string]struct{})
			patterns = append(patterns, route.Path)
		}
		methodsByPath[route.Path][route.Method] = struct{}{}
	}

	matcher, err := httppattern.New(patterns)
	if err != nil {
		return nil, nil, fmt.Errorf("compile HTTP source routes: %w", err)
	}
	allowed := make(map[string][]string, len(methodsByPath))
	for path, methods := range methodsByPath {
		for method := range methods {
			allowed[path] = append(allowed[path], method)
		}
		sort.Strings(allowed[path])
	}
	return matcher, allowed, nil
}

// HTTPSource implements the HTTP source connector.
type HTTPSource struct {
	connectors.FaultGuard
	cfg              *SourceConfig
	slog             *slog.Logger
	c                chan *message.RunnerMessage
	listener         net.Listener
	server           *fasthttp.Server
	admission        chan struct{}
	serveDone        chan struct{}
	shutdownDone     chan struct{}
	limiter          *rate.Limiter
	requestMetrics   telemetry.RequestMetricsObserver
	authMu           sync.RWMutex
	lifecycleMu      sync.Mutex
	closing          bool
	handlers         sync.WaitGroup
	closeOnce        sync.Once
	closeErr         error
	closeChannelOnce sync.Once
	jwtAuth          *jwtauth.Authenticator
	pathMatcher      *httppattern.Matcher
	allowedMethods   map[string][]string
	signature        *signatureVerifier
}

// Produce starts the HTTP server and returns a channel for incoming messages.
func (s *HTTPSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true, Reply: true}
}

func (s *HTTPSource) Produce(ctx context.Context, buffer int) (res <-chan *message.RunnerMessage, err error) {
	s.slog = connectors.LoggerFromContext(ctx)
	s.requestMetrics = telemetry.RequestMetricsObserverFromContext(ctx)
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.closing {
		return nil, fmt.Errorf("HTTP source is closed")
	}
	if s.c != nil {
		return nil, fmt.Errorf("HTTP source can only be started once")
	}

	s.slog.Info("starting HTTP server", "addr", s.cfg.Address, "method", s.cfg.Method, "path", s.cfg.Path, "tls", s.cfg.TLS.Enabled)

	// Create TLS config if enabled
	tlsConfig, err := s.cfg.TLS.BuildServerConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build TLS config: %w", err)
	}

	// Listen on the configured address
	listener, e := net.Listen("tcp", s.cfg.Address)
	if e != nil {
		err = fmt.Errorf("failed to listen: %w", e)
		return
	}

	s.c = make(chan *message.RunnerMessage, buffer)
	s.shutdownDone = make(chan struct{})
	s.admission = make(chan struct{}, s.cfg.MaxConcurrentRequests)

	// Wrap with TLS if enabled
	if tlsConfig != nil {
		s.listener = tls.NewListener(listener, tlsConfig)
	} else {
		s.listener = listener
	}
	s.serveDone = make(chan struct{})
	s.server = &fasthttp.Server{
		// One connection more than the admitted requests, so that the excess gets an answer.
		Concurrency:                  max(s.cfg.MaxConnections, s.cfg.MaxConcurrentRequests+1),
		ReadTimeout:                  s.cfg.ReadTimeout,
		WriteTimeout:                 s.cfg.WriteTimeout,
		IdleTimeout:                  s.cfg.IdleTimeout,
		Handler:                      s.handleRequest,
		MaxRequestBodySize:           int(s.cfg.MaxBodyBytes),
		ReadBufferSize:               s.cfg.MaxHeaderBytes,
		DisablePreParseMultipartForm: s.signature != nil,
		ErrorHandler: func(ctx *fasthttp.RequestCtx, err error) {
			defer s.Recover("HTTP server error handler", func() { ctx.SetStatusCode(fasthttp.StatusInternalServerError) })
			if errors.Is(err, fasthttp.ErrBodyTooLarge) {
				ctx.SetStatusCode(fasthttp.StatusRequestEntityTooLarge)
				ctx.SetBodyString("Request body too large")
				return
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				ctx.SetStatusCode(fasthttp.StatusRequestTimeout)
				return
			}
			ctx.SetStatusCode(fasthttp.StatusBadRequest)
		},
	}

	go func() {
		defer s.Recover("HTTP server")
		s.serveHTTP(s.listener)
		s.stopHandlerAdmission()
		s.handlers.Wait()
		s.closeEventChannel()
		close(s.serveDone)
	}()

	res = s.c
	return
}

func (s *HTTPSource) serveHTTP(listener net.Listener) {
	serveErr := s.server.Serve(listener)
	if serveErr != nil && !errors.Is(serveErr, net.ErrClosed) {
		s.slog.Error("HTTP server error", "error", serveErr)
		s.Fail("HTTP server", serveErr)
	}
}

// handleRequest processes individual HTTP requests with authentication, rate limiting, and size checks.
func (s *HTTPSource) handleRequest(ctx *fasthttp.RequestCtx) {
	defer s.Recover("HTTP request", func() {
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
		ctx.SetBodyString("Internal Server Error")
	})
	if !s.startHandler() {
		s.observeHTTPRequestOutcome(httpOutcomeShutdown)
		s.observeHTTPSaturation(httpOutcomeShutdown)
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusServiceUnavailable)
		// A kept-alive connection outlives the listener: make the client reconnect, so that it
		// reaches the server that replaces this one after a pipeline restart.
		ctx.SetConnectionClose()
		return
	}
	defer s.finishHandler()
	select {
	case s.admission <- struct{}{}:
		defer func() { <-s.admission }()
	default:
		s.observeHTTPRequestOutcome("saturated")
		s.observeHTTPSaturation("concurrent")
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusServiceUnavailable)
		ctx.SetBodyString("Request capacity exceeded")
		return
	}
	startedAt := time.Now()
	deadline := startedAt.Add(s.cfg.Timeout)
	outcome := "success"
	defer func() { s.observeHTTPRequestOutcome(outcome) }()

	method := string(ctx.Method())
	path := string(ctx.Path())

	s.slog.Debug("received HTTP request", "method", method, "path", path)

	// Check rate limit
	if s.limiter != nil && !s.limiter.Allow() {
		outcome = "rate_limited"
		s.observeHTTPSaturation("rate_limited")
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusTooManyRequests)
		ctx.SetBodyString("Rate limit exceeded")
		return
	}

	if s.rejectRoute(ctx, method, path) {
		outcome = httpOutcomeClientError
		return
	}

	// Check body size
	if int64(ctx.Request.Header.ContentLength()) > s.cfg.MaxBodyBytes {
		outcome = httpOutcomeClientError
		ctx.SetStatusCode(fasthttp.StatusRequestEntityTooLarge)
		ctx.SetBodyString("Request body too large")
		return
	}
	if int64(len(ctx.Request.Body())) > s.cfg.MaxBodyBytes {
		outcome = httpOutcomeClientError
		ctx.SetStatusCode(fasthttp.StatusRequestEntityTooLarge)
		ctx.SetBodyString("Request body too large")
		return
	}
	if s.signature != nil {
		if reason := s.signature.verify(&ctx.Request); reason != "" {
			outcome = httpOutcomeClientError
			s.slog.Warn("webhook signature verification failed", "reason", reason)
			ctx.SetStatusCode(fasthttp.StatusUnauthorized)
			ctx.SetBodyString("Unauthorized")
			return
		}
	}

	// Authenticate if enabled
	if s.cfg.Auth.Enabled && !s.authenticate(ctx) {
		outcome = httpOutcomeClientError
		ctx.SetStatusCode(fasthttp.StatusUnauthorized)
		ctx.Response.Header.Set("WWW-Authenticate", s.getAuthChallenge())
		ctx.SetBodyString("Unauthorized")
		return
	}

	// Prepare initial metadata
	metadata := s.extractMetadata(ctx)

	// Validate JWT if configured
	if s.jwtAuth != nil {
		authResult := s.jwtAuth.Authenticate(metadata)
		if !authResult.Verified {
			outcome = httpOutcomeClientError
			s.slog.Warn("JWT validation failed", "error", authResult.Error)
			ctx.SetStatusCode(fasthttp.StatusUnauthorized)
			ctx.Response.Header.Set("WWW-Authenticate", "Bearer realm=\"Events Bridge\"")
			ctx.SetBodyString("Invalid or expired JWT token")
			return
		}
		// Use enriched metadata with JWT claims
		for k, v := range authResult.Metadata {
			metadata[k] = v
		}
	}

	done := make(chan message.ResponseStatus, 1)
	reply := make(chan *message.Reply, 1)
	var files []message.SourceFile
	if s.cfg.AcceptMultipartFiles && strings.HasPrefix(strings.ToLower(string(ctx.Request.Header.ContentType())), "multipart/form-data") {
		var extractErr error
		files, extractErr = extractMultipartFiles(&ctx.Request, s.cfg.MaxBodyBytes)
		if extractErr != nil {
			outcome = httpOutcomeClientError
			ctx.SetStatusCode(fasthttp.StatusBadRequest)
			ctx.SetBodyString(extractErr.Error())
			return
		}
	}

	msg := &HTTPMessage{
		request:   snapshotHTTPRequest(ctx, s.cfg.RequestHeaders),
		deadline:  deadline,
		startedAt: startedAt,
		sensitive: s.sensitiveMetadataKeys(),
		trace: message.TraceContextFrom(func(key string) (string, bool) {
			value := string(ctx.Request.Header.Peek(key))
			return value, value != ""
		}),
		done:     done,
		reply:    reply,
		metadata: metadata,
		files:    files,
	}

	if !s.enqueueMessageUntil(message.NewRunnerMessage(msg), deadline) {
		select {
		case <-s.shutdownDone:
			outcome = httpOutcomeShutdown
			s.observeHTTPSaturation(httpOutcomeShutdown)
			ctx.SetStatusCode(fasthttp.StatusServiceUnavailable)
			return
		default:
		}
		if !time.Now().Before(deadline) {
			outcome = "timeout"
			s.observeHTTPSaturation("timeout")
			setTechnicalRequestID(ctx)
			ctx.SetStatusCode(fasthttp.StatusGatewayTimeout)
			return
		}
		outcome = httpOutcomeShutdown
		s.observeHTTPSaturation(httpOutcomeShutdown)
		ctx.SetStatusCode(fasthttp.StatusServiceUnavailable)
		return
	}

	// Wait for Ack/Nak or reply
	s.processResponseUntil(ctx, done, reply, deadline)
	outcome = httpOutcomeForStatus(ctx.Response.StatusCode())
}

func (s *HTTPSource) rejectRoute(ctx *fasthttp.RequestCtx, method, path string) bool {
	if s.cfg.Method != "" && method != s.cfg.Method {
		ctx.SetStatusCode(fasthttp.StatusMethodNotAllowed)
		ctx.Response.Header.Set("Allow", s.cfg.Method)
		return true
	}
	if s.cfg.Path != "" && path != s.cfg.Path {
		ctx.SetStatusCode(fasthttp.StatusNotFound)
		return true
	}
	if s.pathMatcher == nil {
		return false
	}
	match, ok := s.pathMatcher.Match(path)
	if !ok {
		ctx.SetStatusCode(fasthttp.StatusNotFound)
		return true
	}
	methods := s.allowedMethods[match.Pattern]
	if slices.Contains(methods, method) {
		return false
	}
	ctx.SetStatusCode(fasthttp.StatusMethodNotAllowed)
	ctx.Response.Header.Set("Allow", strings.Join(methods, ", "))
	return true
}

func (s *HTTPSource) observeHTTPRequestOutcome(outcome string) {
	if s.requestMetrics != nil {
		s.requestMetrics.HTTPRequestOutcome(outcome)
	}
}

func (s *HTTPSource) observeHTTPSaturation(reason string) {
	if s.requestMetrics != nil {
		s.requestMetrics.HTTPRequestSaturation(reason)
	}
}

func httpOutcomeForStatus(status int) string {
	switch {
	case status >= 200 && status < 300:
		return "success"
	case status >= 400 && status < 500:
		return "application_error"
	case status == fasthttp.StatusServiceUnavailable:
		return httpOutcomeShutdown
	case status == fasthttp.StatusGatewayTimeout:
		return "timeout"
	default:
		return "failed"
	}
}

func snapshotHTTPRequest(ctx *fasthttp.RequestCtx, selectedHeaders []string) *message.HTTPRequest {
	request := &message.HTTPRequest{
		Method:  string(append([]byte(nil), ctx.Method()...)),
		Path:    string(append([]byte(nil), ctx.Path()...)),
		Query:   make(map[string][]string),
		Headers: make(map[string][]string),
		Body:    append([]byte(nil), ctx.Request.Body()...),
		ID:      append([]byte(nil), ctx.Request.Header.Peek("X-Request-ID")...),
	}
	for key, value := range ctx.QueryArgs().All() {
		name := string(append([]byte(nil), key...))
		request.Query[name] = append(request.Query[name], string(append([]byte(nil), value...)))
	}
	for _, configured := range selectedHeaders {
		name := strings.TrimSpace(configured)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if _, exists := request.Headers[key]; exists {
			continue
		}
		values := ctx.Request.Header.PeekAll(name)
		if len(values) == 0 {
			continue
		}
		for _, value := range values {
			request.Headers[key] = append(request.Headers[key], string(append([]byte(nil), value...)))
		}
	}
	return request
}

func (s *HTTPSource) startHandler() bool {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.closing {
		return false
	}
	s.handlers.Add(1)
	return true
}

func (s *HTTPSource) finishHandler() {
	s.handlers.Done()
}

func (s *HTTPSource) enqueueMessage(msg *message.RunnerMessage) bool {
	return s.enqueueMessageUntil(msg, time.Time{})
}

func (s *HTTPSource) enqueueMessageUntil(msg *message.RunnerMessage, deadline time.Time) bool {
	var timeout <-chan time.Time
	var timer *time.Timer
	if !deadline.IsZero() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		timer = time.NewTimer(remaining)
		timeout = timer.C
		defer timer.Stop()
	}
	select {
	case s.c <- msg:
		return true
	case <-s.shutdownDone:
		return false
	case <-timeout:
		return false
	}
}

func (s *HTTPSource) stopHandlerAdmission() {
	s.lifecycleMu.Lock()
	if !s.closing {
		s.closing = true
		if s.shutdownDone != nil {
			close(s.shutdownDone)
		}
	}
	s.lifecycleMu.Unlock()
}

func (s *HTTPSource) closeEventChannel() {
	s.closeChannelOnce.Do(func() {
		if s.c != nil {
			close(s.c)
		}
	})
}

func (s *HTTPSource) finishWithoutServer() {
	s.stopHandlerAdmission()
	s.handlers.Wait()
	s.closeEventChannel()
}

func extractMultipartFiles(req *fasthttp.Request, maxBodyBytes int64) (files []message.SourceFile, resultErr error) {
	if maxBodyBytes <= 0 || maxBodyBytes >= int64(^uint(0)>>1) {
		return nil, errors.New("multipart request limit is invalid")
	}
	form, err := req.MultipartFormWithLimit(int(maxBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("invalid multipart request: %w", err)
	}
	defer req.RemoveMultipartFormFiles()
	seen := make(map[string]struct{})
	var totalBytes int64
	for _, headers := range form.File {
		for _, header := range headers {
			name := strings.ReplaceAll(header.Filename, "\\", "/")
			if !fs.ValidPath(name) || pathpkg.IsAbs(name) || name == "." {
				return nil, fmt.Errorf("invalid multipart filename %q", name)
			}
			if _, ok := seen[name]; ok {
				return nil, fmt.Errorf("duplicate multipart filename %q", name)
			}
			seen[name] = struct{}{}
			file, err := header.Open()
			if err != nil {
				return nil, fmt.Errorf("open multipart file %q: %w", name, err)
			}
			data, readErr := io.ReadAll(io.LimitReader(file, maxBodyBytes+1))
			closeErr := file.Close()
			if err := errors.Join(readErr, closeErr); err != nil {
				return nil, fmt.Errorf("read multipart file %q: %w", name, err)
			}
			if int64(len(data)) > maxBodyBytes {
				return nil, fmt.Errorf("multipart file %q exceeds %d bytes", name, maxBodyBytes)
			}
			totalBytes += int64(len(data))
			if totalBytes > maxBodyBytes {
				return nil, fmt.Errorf("multipart files exceed %d bytes in total", maxBodyBytes)
			}
			files = append(files, message.SourceFile{Path: name, Data: data})
		}
	}
	return files, nil
}

// extractMetadata extracts HTTP headers and request info as metadata.
func (s *HTTPSource) extractMetadata(ctx *fasthttp.RequestCtx) map[string]string {
	metadata := make(map[string]string)
	header := &ctx.Request.Header
	keys := header.PeekKeys()
	for _, k := range keys {
		key := string(k)
		if message.IsTraceHeader(key) {
			continue
		}
		v := header.PeekAll(key)
		values := make([]string, len(v))
		for i, val := range v {
			values[i] = string(val)
		}
		joined, ok := message.JoinHeaderValues(key, values)
		if !ok {
			continue
		}
		metadata[strings.ToLower(key)] = joined
	}
	metadata["method"] = string(ctx.Method())
	metadata["path"] = string(ctx.Path())
	return metadata
}

// sensitiveMetadataKeys returns the configured credential header names, which are the API key
// header and the JWT token metadata key. It reads the auth configuration under authMu.
func (s *HTTPSource) sensitiveMetadataKeys() []string {
	s.authMu.RLock()
	defer s.authMu.RUnlock()
	var keys []string
	if s.cfg.Auth.Type == "apikey" && s.cfg.Auth.HeaderName != "" {
		keys = append(keys, s.cfg.Auth.HeaderName)
	}
	if s.cfg.JWT != nil && s.cfg.JWT.Enabled && s.cfg.JWT.TokenMetadataKey != "" {
		keys = append(keys, s.cfg.JWT.TokenMetadataKey)
	}
	if s.signature != nil {
		keys = append(keys, s.signature.header)
	}
	return keys
}

// authenticate checks request authentication based on the configured auth type.
func (s *HTTPSource) authenticate(ctx *fasthttp.RequestCtx) bool {
	s.authMu.RLock()
	defer s.authMu.RUnlock()

	switch s.cfg.Auth.Type {
	case "basic":
		return s.authenticateBasic(ctx)
	case "bearer":
		return s.authenticateBearer(ctx)
	case "apikey":
		return s.authenticateAPIKey(ctx)
	default:
		return false
	}
}

// authenticateBasic performs HTTP Basic authentication.
func (s *HTTPSource) authenticateBasic(ctx *fasthttp.RequestCtx) bool {
	authHeader := string(ctx.Request.Header.Peek("Authorization"))
	if !strings.HasPrefix(authHeader, "Basic ") {
		return false
	}

	// Decode base64
	payload := strings.TrimPrefix(authHeader, "Basic ")
	decoded, err := base64.StdEncoding.DecodeString(payload)
	if err != nil {
		return false
	}

	// Split username:password
	pair := string(decoded)
	idx := strings.IndexByte(pair, ':')
	if idx == -1 {
		return false
	}

	username := pair[:idx]
	password := pair[idx+1:]

	// Use constant-time comparison to prevent timing attacks
	usernameMatch := secrets.Equal(username, s.cfg.Auth.Username)
	passwordMatch := secrets.Equal(password, s.cfg.Auth.Password)

	return usernameMatch && passwordMatch
}

// authenticateBearer performs Bearer token authentication.
func (s *HTTPSource) authenticateBearer(ctx *fasthttp.RequestCtx) bool {
	authHeader := string(ctx.Request.Header.Peek("Authorization"))
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return false
	}

	token := strings.TrimPrefix(authHeader, "Bearer ")
	return s.isValidToken(token)
}

// authenticateAPIKey performs API key authentication via custom header.
func (s *HTTPSource) authenticateAPIKey(ctx *fasthttp.RequestCtx) bool {
	apiKey := string(ctx.Request.Header.Peek(s.cfg.Auth.HeaderName))
	return s.isValidToken(apiKey)
}

// isValidToken checks if a token is in the list of valid tokens using constant-time comparison.
func (s *HTTPSource) isValidToken(token string) bool {
	if token == "" {
		return false
	}
	for _, validToken := range s.cfg.Auth.Tokens {
		if validToken != "" && secrets.Equal(token, validToken) {
			return true
		}
	}
	return false
}

// getAuthChallenge returns the appropriate WWW-Authenticate header value.
func (s *HTTPSource) getAuthChallenge() string {
	switch s.cfg.Auth.Type {
	case "basic":
		return "Basic realm=\"Events Bridge\""
	case "bearer":
		return "Bearer realm=\"Events Bridge\""
	default:
		return ""
	}
}

// processResponse handles the response from the message processing pipeline.
func (s *HTTPSource) processResponse(ctx *fasthttp.RequestCtx, done chan message.ResponseStatus, reply chan *message.Reply) {
	s.processResponseUntil(ctx, done, reply, time.Now().Add(s.cfg.Timeout))
}

func (s *HTTPSource) processResponseUntil(ctx *fasthttp.RequestCtx, done chan message.ResponseStatus, reply chan *message.Reply, deadline time.Time) {
	r, status, timeout, shuttingDown := awaitResponseUntil(deadline, done, reply, s.shutdownDone)
	if shuttingDown {
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusServiceUnavailable)
		return
	}
	if timeout {
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusGatewayTimeout)
		return
	}

	if r != nil {
		s.processReply(ctx, r)
		return
	}

	if status != nil {
		s.processResponseStatus(ctx, *status)
	}
}

func (s *HTTPSource) processReply(ctx *fasthttp.RequestCtx, reply *message.Reply) {
	if reply.Response != nil {
		s.processExplicitHTTPResponse(ctx, reply.Response)
		return
	}
	// A plain payload is the whole response body. Request metadata is never copied into headers.
	if responseExceedsLimit(nil, reply.Data, s.cfg.MaxResponseBytes) {
		setExplicitResponseFailure(ctx)
		return
	}
	statusCode := fasthttp.StatusOK
	if len(reply.Data) == 0 {
		statusCode = fasthttp.StatusNoContent
	}
	code, set, err := message.ReplyStatus(reply.Metadata)
	if err != nil {
		setExplicitResponseFailure(ctx)
		return
	}
	if set {
		statusCode = code
	}
	ctx.SetStatusCode(statusCode)
	ctx.SetBody(reply.Data)
}

func (s *HTTPSource) processResponseStatus(ctx *fasthttp.RequestCtx, status message.ResponseStatus) {
	switch status {
	case message.ResponseStatusAck:
		ctx.SetStatusCode(fasthttp.StatusAccepted)
	case message.ResponseStatusTimeout:
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusGatewayTimeout)
	case message.ResponseStatusNak, message.ResponseStatusError:
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
	default:
		setTechnicalRequestID(ctx)
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
	}
}

func setTechnicalRequestID(ctx *fasthttp.RequestCtx) {
	if requestID := ctx.Request.Header.Peek("X-Request-ID"); len(requestID) > 0 {
		ctx.Response.Header.SetBytesKV([]byte("X-Request-ID"), append([]byte(nil), requestID...))
	}
}

func (s *HTTPSource) processExplicitHTTPResponse(ctx *fasthttp.RequestCtx, response *message.Response) {
	if s.cfg != nil && responseExceedsLimit(response.Headers, response.Body, s.cfg.MaxResponseBytes) {
		s.slog.Error("explicit HTTP response exceeds configured size limit", "limit", s.cfg.MaxResponseBytes)
		setExplicitResponseFailure(ctx)
		return
	}
	status := response.StatusCode
	if status == 0 {
		status = fasthttp.StatusOK
		if len(response.Body) == 0 {
			status = fasthttp.StatusNoContent
		}
	}
	if status < 200 || status > 599 {
		s.slog.Error("invalid explicit HTTP response status", "status", status)
		setExplicitResponseFailure(ctx)
		return
	}
	for name, values := range response.Headers {
		if !httpguts.ValidHeaderFieldName(name) {
			s.slog.Error("invalid explicit HTTP response header name", "name", name)
			setExplicitResponseFailure(ctx)
			return
		}
		switch strings.ToLower(name) {
		case "connection", "content-length", "keep-alive", "proxy-connection", "trailer", "transfer-encoding", "upgrade":
			s.slog.Error("explicit HTTP response cannot set a transport-managed header", "name", name)
			setExplicitResponseFailure(ctx)
			return
		}
		for _, value := range values {
			if !httpguts.ValidHeaderFieldValue(value) {
				s.slog.Error("invalid explicit HTTP response header value", "name", name)
				setExplicitResponseFailure(ctx)
				return
			}
			ctx.Response.Header.Add(name, value)
		}
	}
	ctx.SetStatusCode(status)
	if status == fasthttp.StatusNoContent || status == fasthttp.StatusResetContent || status == fasthttp.StatusNotModified {
		return
	}
	ctx.SetBody(response.Body)
}

func responseExceedsLimit(headers map[string][]string, body []byte, limit int64) bool {
	if limit <= 0 {
		return false
	}
	total := int64(len(body))
	for name, values := range headers {
		for _, value := range values {
			total += int64(len(name) + len(value) + 4)
			if total > limit {
				return true
			}
		}
	}
	return total > limit
}

func setExplicitResponseFailure(ctx *fasthttp.RequestCtx) {
	ctx.Response.Reset()
	setTechnicalRequestID(ctx)
	ctx.SetStatusCode(fasthttp.StatusBadGateway)
}

func awaitResponse(timeout time.Duration, done <-chan message.ResponseStatus, reply <-chan *message.Reply, shutdown <-chan struct{}) (*message.Reply, *message.ResponseStatus, bool, bool) {
	return awaitResponseUntil(time.Now().Add(timeout), done, reply, shutdown)
}

func awaitResponseUntil(deadline time.Time, done <-chan message.ResponseStatus, reply <-chan *message.Reply, shutdown <-chan struct{}) (*message.Reply, *message.ResponseStatus, bool, bool) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		select {
		case result := <-reply:
			return result, nil, false, false
		default:
		}
		select {
		case status := <-done:
			return nil, &status, false, false
		default:
		}
		return nil, nil, true, false
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case result := <-reply:
		return result, nil, false, false
	case status := <-done:
		// Ack publishes the reply before the status, and select picks at random when both are ready.
		select {
		case result := <-reply:
			return result, nil, false, false
		default:
			return nil, &status, false, false
		}
	case <-timer.C:
		return nil, nil, true, false
	case <-shutdown:
		// Prefer a result already published by the pipeline to a shutdown 503.
		select {
		case result := <-reply:
			return result, nil, false, false
		default:
		}
		select {
		case status := <-done:
			return nil, &status, false, false
		default:
			return nil, nil, false, true
		}
	}
}

// Close stops the HTTP server and releases resources.
func (s *HTTPSource) Close() (err error) {
	s.closeOnce.Do(func() {
		s.stopHandlerAdmission()
		if s.listener != nil {
			s.closeErr = s.listener.Close()
		}
		if s.serveDone != nil {
			<-s.serveDone
		} else {
			s.finishWithoutServer()
		}
		if s.jwtAuth != nil {
			if closeErr := s.jwtAuth.Close(); closeErr != nil {
				s.slog.Warn("failed to close JWT authenticator", "error", closeErr)
			}
		}
	})
	return s.closeErr
}

// StableEventID marks GetID as usable for deduplication.
func (*HTTPSource) StableEventID() {}

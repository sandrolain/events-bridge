package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/expr-lang/expr"
	"github.com/expr-lang/expr/vm"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type SourceConfig struct {
	Address               string           `mapstructure:"address"`
	Path                  string           `mapstructure:"path"`
	Timeout               time.Duration    `mapstructure:"timeout"`
	TLS                   tlsconfig.Config `mapstructure:"tls"`
	MaxBodyBytes          int64            `mapstructure:"maxBodyBytes"`
	MaxConcurrentRequests int              `mapstructure:"maxConcurrentRequests"`
	JWT                   jwtauth.Config   `mapstructure:"jwt"`
	Tools                 []ToolConfig     `mapstructure:"tools"`
}
type ToolConfig struct {
	Name         string         `mapstructure:"name"`
	Description  string         `mapstructure:"description"`
	InputSchema  map[string]any `mapstructure:"inputSchema"`
	OutputSchema map[string]any `mapstructure:"outputSchema"`
	// AllowIf controls visibility; missing claims deny on evaluation errors, but comparisons
	// such as claims.missing != "x" can evaluate to true.
	AllowIf string `mapstructure:"allowIf"`
	program *vm.Program
	input   *jsonschema.Resolved
	output  *jsonschema.Resolved
}

// RequiresSourceReply reports that a tool result can only be returned through the source reply.
func (*SourceConfig) RequiresSourceReply() bool { return true }

// CheckHold refuses retry.maxElapsed because a caller waits for the result.
func (*SourceConfig) CheckHold() error { return connectors.ErrCallerWaiting }

func NewSourceConfig() any { return &SourceConfig{} }

type Source struct {
	connectors.FaultGuard
	cfg                *SourceConfig
	validator          *jwtauth.Validator
	server             *http.Server
	listener           net.Listener
	messages           chan *message.RunnerMessage
	shutdown           chan struct{}
	serveDone          chan struct{}
	mu                 sync.Mutex
	senders            sync.WaitGroup
	closed             bool
	started            bool
	stopOnce           sync.Once
	closeOnce          sync.Once
	validatorCloseOnce sync.Once
	validatorCloseErr  error
	closeErr           error
	sem                chan struct{}
	callSem            chan struct{}
	validationSem      chan struct{}
}

func NewSource(value any) (connectors.Source, error) {
	cfg, ok := value.(*SourceConfig)
	if !ok || cfg == nil {
		return nil, fmt.Errorf("invalid config type: %T", value)
	}
	if cfg.Address == "" {
		cfg.Address = "127.0.0.1:8090"
	}
	if cfg.Path == "" {
		cfg.Path = "/mcp"
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = 4 << 20
	}
	if cfg.MaxConcurrentRequests == 0 {
		cfg.MaxConcurrentRequests = 128
	}
	if !strings.HasPrefix(cfg.Path, "/") || strings.ContainsAny(cfg.Path, "?#") {
		return nil, fmt.Errorf("path must be an absolute path without query or fragment")
	}
	if cfg.Timeout <= 0 || cfg.MaxBodyBytes <= 0 || cfg.MaxConcurrentRequests <= 0 {
		return nil, fmt.Errorf("timeout, maxBodyBytes and maxConcurrentRequests must be positive")
	}
	if !cfg.JWT.Enabled {
		return nil, fmt.Errorf("jwt.enabled must be true")
	}
	if len(cfg.Tools) == 0 {
		return nil, fmt.Errorf("at least one tool is required")
	}
	if err := validateTools(cfg); err != nil {
		return nil, err
	}
	validator, err := jwtauth.NewValidator(&cfg.JWT, slog.Default())
	if err != nil {
		return nil, err
	}
	return &Source{cfg: cfg, validator: validator, shutdown: make(chan struct{}), serveDone: make(chan struct{}), sem: make(chan struct{}, cfg.MaxConcurrentRequests), callSem: make(chan struct{}, cfg.MaxConcurrentRequests), validationSem: make(chan struct{}, 16)}, nil
}
func validateTools(cfg *SourceConfig) error {
	names := map[string]bool{}
	for i := range cfg.Tools {
		t := &cfg.Tools[i]
		if strings.TrimSpace(t.Name) == "" || names[t.Name] {
			return fmt.Errorf("tools[%d].name must be non-empty and unique", i)
		}
		names[t.Name] = true
		schema, err := parseSchema(t.InputSchema)
		if err != nil {
			return fmt.Errorf("tools[%d].inputSchema: %w", i, err)
		}
		if schema.Schema().Type != "object" {
			return fmt.Errorf("tools[%d].inputSchema must have type object", i)
		}
		t.input = schema
		if t.OutputSchema != nil {
			t.output, err = parseSchema(t.OutputSchema)
			if err != nil {
				return fmt.Errorf("tools[%d].outputSchema: %w", i, err)
			}
		}
		if t.AllowIf != "" {
			t.program, err = expr.Compile(t.AllowIf, expr.Env(map[string]any{"claims": map[string]any{}}), expr.AsBool())
			if err != nil {
				return fmt.Errorf("tools[%d].allowIf: %w", i, err)
			}
		}
	}
	return nil
}
func parseSchema(raw map[string]any) (*jsonschema.Resolved, error) {
	b, err := json.Marshal(raw)
	if err != nil {
		return nil, err
	}
	var s jsonschema.Schema
	if err = json.Unmarshal(b, &s); err != nil {
		return nil, err
	}
	return s.Resolve(nil)
}
func (s *Source) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("MCP source is closed")
	}
	if s.started {
		return nil, fmt.Errorf("MCP source can only be started once")
	}
	s.started = true
	tlsCfg, err := s.cfg.TLS.BuildServerConfig()
	if err != nil {
		return nil, errors.Join(err, s.closeValidator())
	}
	ln, err := net.Listen("tcp", s.cfg.Address)
	if err != nil {
		return nil, errors.Join(err, s.closeValidator())
	}
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}
	s.listener = ln
	s.messages = make(chan *message.RunnerMessage, buffer)
	s.server = &http.Server{Handler: s.handler(), ReadHeaderTimeout: s.cfg.Timeout, ReadTimeout: s.cfg.Timeout, WriteTimeout: 2 * s.cfg.Timeout, MaxHeaderBytes: 16 << 10}
	go func() {
		defer s.Recover("MCP server")
		defer close(s.serveDone)
		defer s.stopMessages()
		if err := s.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("MCP source server stopped", "error", err)
			s.Fail("MCP server", err)
		}
	}()
	return s.messages, nil
}
func (s *Source) handler() http.Handler {
	sdk := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server { return s.forRequest(r) }, &mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true, MaxRequestBodyBytes: s.cfg.MaxBodyBytes})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer s.Recover("MCP request", func() { http.Error(w, "internal server error", http.StatusInternalServerError) })
		if r.URL.Path != s.cfg.Path {
			http.NotFound(w, r)
			return
		}
		token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if token == "" || token == r.Header.Get("Authorization") {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if len(token) > 16<<10 || strings.Count(token, ".") != 2 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		select {
		case s.validationSem <- struct{}{}:
		default:
			http.Error(w, "too many requests", http.StatusServiceUnavailable)
			return
		}
		claims, err := s.validator.ValidateToken(token)
		<-s.validationSem
		sub, ok := claims["sub"].(string)
		if err != nil || !ok || strings.TrimSpace(sub) == "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		default:
			http.Error(w, "too many requests", http.StatusServiceUnavailable)
			return
		}
		ctx := context.WithValue(r.Context(), claimsContextKey{}, map[string]any(claims))
		r = r.WithContext(ctx)
		sdk.ServeHTTP(w, r)
	})
}

type claimsContextKey struct{}

func (s *Source) forRequest(r *http.Request) *mcp.Server {
	claims, ok := r.Context().Value(claimsContextKey{}).(map[string]any)
	// The tool list depends on the caller's claims, so it must never be cached for other callers.
	server := mcp.NewServer(&mcp.Implementation{Name: "events-bridge-mcp", Version: "1"}, &mcp.ServerOptions{
		SetCacheable: func(_ context.Context, _ mcp.Request, c *mcp.Cacheable) {
			defer s.Recover("MCP cache scope callback")
			c.CacheScope = "private"
		},
	})
	if !ok || claims == nil {
		return server
	}
	for _, t := range s.cfg.Tools {
		if t.AllowIf == "" {
			continue
		}
		v, err := vm.Run(t.program, map[string]any{"claims": claims})
		allowed, ok := v.(bool)
		if err != nil || !ok || !allowed {
			continue
		}
		client, valid := claims["sub"].(string)
		if !valid {
			client = ""
		}
		tool := &mcp.Tool{Name: t.Name, Description: t.Description, InputSchema: t.InputSchema}
		// A nil map in the interface field would be sent as "outputSchema": null.
		if t.OutputSchema != nil {
			tool.OutputSchema = t.OutputSchema
		}
		server.AddTool(tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			// Legacy protocol revisions do not propagate HTTP cancellation through the SDK.
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := context.AfterFunc(r.Context(), cancel)
			defer stop()
			if r.Context().Err() != nil {
				cancel()
			}
			return s.call(ctx, req, t, client), nil
		})
	}
	return server
}
func (s *Source) stopMessages() {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.shutdown)
		s.mu.Unlock()
		s.senders.Wait()
		if s.messages != nil {
			close(s.messages)
		}
	})
}

func (s *Source) Close() error {
	s.closeOnce.Do(func() {
		s.stopMessages()
		if s.server != nil {
			ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeout)
			defer cancel()
			s.closeErr = s.server.Shutdown(ctx)
			if s.closeErr != nil {
				s.closeErr = errors.Join(s.closeErr, s.server.Close())
			}
			<-s.serveDone
		}
		s.closeErr = errors.Join(s.closeErr, s.closeValidator())
	})
	return s.closeErr
}

func (s *Source) closeValidator() error {
	s.validatorCloseOnce.Do(func() { s.validatorCloseErr = s.validator.Close() })
	return s.validatorCloseErr
}

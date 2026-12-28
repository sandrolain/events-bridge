package main

import (
	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestMCPSourceRejectsJWTFailOnError(t *testing.T) {
	cfg := NewSourceConfig()
	err := utils.ParseConfig(map[string]any{"jwt": map[string]any{"failOnError": true}}, cfg)
	if err == nil || !strings.Contains(err.Error(), "failOnError") {
		t.Fatalf("ParseConfig error = %v, want error naming failOnError", err)
	}
}

func testConfig() *SourceConfig {
	return &SourceConfig{JWT: jwtauth.Config{Enabled: true, JWKsURL: "http://127.0.0.1:1/jwks", Issuer: "issuer", Audience: "aud", JWKsRefreshInterval: time.Hour}, Tools: []ToolConfig{{Name: "read", InputSchema: map[string]any{"type": "object"}}}}
}

func TestNewSourceOptionValidation(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	tests := []struct {
		name string
		edit func(*SourceConfig)
	}{
		{"jwt disabled", func(c *SourceConfig) { c.JWT.Enabled = false }},
		{"no tools", func(c *SourceConfig) { c.Tools = nil }},
		{"empty tool name", func(c *SourceConfig) { c.Tools[0].Name = " " }},
		{"duplicate tool name", func(c *SourceConfig) { c.Tools = append(c.Tools, c.Tools[0]) }},
		{"missing schema", func(c *SourceConfig) { c.Tools[0].InputSchema = nil }},
		{"non-object schema", func(c *SourceConfig) { c.Tools[0].InputSchema = map[string]any{"type": "string"} }},
		{"invalid schema ref", func(c *SourceConfig) {
			c.Tools[0].InputSchema = map[string]any{"type": "object", "$ref": "#/$defs/missing"}
		}},
		{"invalid output schema", func(c *SourceConfig) { c.Tools[0].OutputSchema = map[string]any{"$ref": "#/$defs/missing"} }},
		{"undeclared identifier", func(c *SourceConfig) { c.Tools[0].AllowIf = `role != "blocked"` }},
		{"invalid expression", func(c *SourceConfig) { c.Tools[0].AllowIf = "claims.roles &&" }},
		{"non-boolean expression", func(c *SourceConfig) { c.Tools[0].AllowIf = `"text"` }},
		{"bad path", func(c *SourceConfig) { c.Path = "mcp?x" }},
		{"bad timeout", func(c *SourceConfig) { c.Timeout = -1 }},
		{"bad body limit", func(c *SourceConfig) { c.MaxBodyBytes = -1 }},
		{"bad concurrency", func(c *SourceConfig) { c.MaxConcurrentRequests = -1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.JWT.JWKsURL = jwks.URL()
			tt.edit(cfg)
			want := map[string]string{"jwt disabled": "jwt.enabled", "no tools": "at least one tool", "empty tool name": "name must be non-empty and unique", "duplicate tool name": "name must be non-empty and unique", "missing schema": "inputSchema", "non-object schema": "inputSchema must have type object", "invalid schema ref": "inputSchema", "invalid output schema": "outputSchema", "invalid expression": "allowIf", "undeclared identifier": "unknown name role", "non-boolean expression": "allowIf", "bad path": "path must", "bad timeout": "must be positive", "bad body limit": "must be positive", "bad concurrency": "must be positive"}[tt.name]
			if _, err := NewSource(cfg); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("expected error containing %q, got %v", want, err)
			}
		})
	}
}

func TestNewSourceAndCloseTwice(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = src.Close(); err != nil {
		t.Fatal(err)
	}
	if err = src.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestProduceCloseTwice(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.Address = "127.0.0.1:0"
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = src.Produce(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	if err = src.Close(); err != nil {
		t.Fatal(err)
	}
	if err = src.Close(); err != nil {
		t.Fatal(err)
	}
}

type bearerTransport struct{ token string }

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

func TestHTTPAuthorization(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.JWT.AllowedAlgorithms = []string{"RS256"}
	cfg.Address = "127.0.0.1:0"
	cfg.Tools = []ToolConfig{{Name: "read", InputSchema: map[string]any{"type": "object"}, AllowIf: `"reader" in claims.roles`}, {Name: "write", InputSchema: map[string]any{"type": "object"}, AllowIf: `"writer" in claims.roles`}, {Name: "never", InputSchema: map[string]any{"type": "object"}}}
	raw, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := raw.(*Source)
	if _, err = s.Produce(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	url := "http://" + s.listener.Addr().String() + "/mcp"
	token := func(mod func(jwt.MapClaims)) string {
		c := jwt.MapClaims{"iss": "issuer", "aud": "aud", "sub": "user", "exp": time.Now().Add(time.Hour).Unix()}
		if mod != nil {
			mod(c)
		}
		v, e := jwks.CreateValidToken(c)
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	for name, auth := range map[string]string{"none": "", "non bearer": "Basic abc", "malformed": "Bearer bad", "expired": "Bearer " + token(func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() }), "audience": "Bearer " + token(func(c jwt.MapClaims) { c["aud"] = "wrong" }), "issuer": "Bearer " + token(func(c jwt.MapClaims) { c["iss"] = "wrong" }), "subject": "Bearer " + token(func(c jwt.MapClaims) { delete(c, "sub") })} {
		t.Run(name, func(t *testing.T) {
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader("{}"))
			req.Header.Set("Authorization", auth)
			resp, e := http.DefaultClient.Do(req)
			if e != nil {
				t.Fatal(e)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 401 {
				t.Fatalf("status %d", resp.StatusCode)
			}
		})
	}
	for _, role := range []string{"reader", "writer", "missing"} {
		t.Run(role, func(t *testing.T) {
			tok := token(func(c jwt.MapClaims) {
				if role != "missing" {
					c["roles"] = []string{role}
				}
			})
			client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
			session, e := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: &http.Client{Transport: bearerTransport{tok}}, DisableStandaloneSSE: true}, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer func() {
				if e := session.Close(); e != nil {
					t.Error(e)
				}
			}()
			list, e := session.ListTools(t.Context(), nil)
			if e != nil {
				t.Fatal(e)
			}
			expected := map[string]string{"reader": "read", "writer": "write", "missing": ""}[role]
			if expected == "" {
				if len(list.Tools) != 0 {
					t.Fatalf("tools: %v", list.Tools)
				}
			} else if len(list.Tools) != 1 || list.Tools[0].Name != expected {
				t.Fatalf("tools: %v", list.Tools)
			}
			_, e = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "never", Arguments: map[string]any{}})
			if e == nil {
				t.Fatal("hidden tool call succeeded")
			}
		})
	}
	testConcurrentAndLimits(t, s, cfg, url, token)
}

func testConcurrentAndLimits(t *testing.T, s *Source, cfg *SourceConfig, url string, token func(func(jwt.MapClaims)) string) {
	t.Helper()
	reader := token(func(c jwt.MapClaims) { c["roles"] = []string{"reader"} })
	writer := token(func(c jwt.MapClaims) { c["roles"] = []string{"writer"} })
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tok, want := reader, "read"
			if i%2 == 1 {
				tok, want = writer, "write"
			}
			client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
			session, e := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: &http.Client{Transport: bearerTransport{tok}}, DisableStandaloneSSE: true}, nil)
			if e != nil {
				t.Error(e)
				return
			}
			defer func() {
				if e := session.Close(); e != nil {
					t.Error(e)
				}
			}()
			list, e := session.ListTools(t.Context(), nil)
			if e != nil {
				t.Error(e)
				return
			}
			if len(list.Tools) != 1 || list.Tools[0].Name != want {
				t.Errorf("wanted %s, got %v", want, list.Tools)
			}
		}(i)
	}
	wg.Wait()
	request := func(body string) int {
		req, e := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer "+reader)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		resp, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	for i := 0; i < cap(s.sem); i++ {
		s.sem <- struct{}{}
	}
	if got := request("{}"); got != http.StatusServiceUnavailable {
		t.Errorf("full limit: %d", got)
	}
	for i := 0; i < cap(s.sem); i++ {
		<-s.sem
	}
	valid := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	if got := request(valid); got != http.StatusOK {
		t.Errorf("valid body status: %d", got)
	}
	if got := request(valid + strings.Repeat(" ", int(cfg.MaxBodyBytes))); got != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized body status: %d", got)
	}

}

func TestProduceBusyPortThenClose(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.Address = l.Addr().String()
	s, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Produce(t.Context(), 0); err == nil {
		t.Fatal("expected listen error")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestClosedSourceCannotStart(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.Address = "127.0.0.1:0"
	raw, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Produce(t.Context(), 0); err == nil {
		t.Fatal("start after close succeeded")
	}
}

func TestConcurrentProduceClose(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.Address = "127.0.0.1:0"
	raw, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = raw.Produce(t.Context(), 0); _ = raw.Close() }()
	}
	wg.Wait()
}

func TestValidationLimitAndTokenShape(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	raw, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := raw.(*Source)
	defer s.Close()
	for i := 0; i < cap(s.validationSem); i++ {
		s.validationSem <- struct{}{}
	}
	for _, tc := range []struct {
		token  string
		status int
	}{{"a.b.c", 503}, {"invalid", 401}, {strings.Repeat("a", 16385) + ".b.c", 401}} {
		req := httptest.NewRequest(http.MethodPost, "/mcp", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		s.handler().ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("status: got %d want %d", w.Code, tc.status)
		}
	}
	if len(s.sem) != 0 {
		t.Fatal("unauthenticated requests consumed request slots")
	}
}

func TestUnexpectedServerStopClosesMessages(t *testing.T) {
	s, ch, _ := startCalls(t, time.Second, 0)
	if err := s.listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("unexpected message")
		}
	case <-time.After(time.Second):
		t.Fatal("message channel remains open")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFailedProduceCannotRestart(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	cfg := testConfig()
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.Address = "invalid"
	raw, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Produce(t.Context(), 0); err == nil {
		t.Fatal("expected listen error")
	}
	cfg.Address = "127.0.0.1:0"
	if _, err := raw.Produce(t.Context(), 0); err == nil {
		t.Fatal("restarted with closed validator")
	}
}

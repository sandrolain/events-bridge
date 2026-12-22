//go:build e2e

package mcpe2e

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/testers/e2e/internal/bridgefixture"
	"github.com/stretchr/testify/require"
)

type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

// TestMCPSource runs the built bridge with the shipped example configuration.
func TestMCPSource(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_MCP_E2E") != "1" {
		t.Skip("run through task test-e2e-mcp")
	}
	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	runDir := t.TempDir()
	binDir := filepath.Join(runDir, "bin")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	require.NoError(t, bridgefixture.Build(ctx, root, binDir, filepath.Join(runDir, "tmp"), "mcp", "jsonata"))

	jwks := jwtauth.SetupMockJWKSServer(t)
	t.Cleanup(jwks.Close)
	address := freeAddress(t)

	example, err := os.ReadFile(filepath.Join(root, "examples/mcp-source/config.yaml")) // #nosec G304 -- repository example.
	require.NoError(t, err)
	cfg := replace(t, string(example), "127.0.0.1:8090", address)
	cfg = replace(t, cfg, "http://127.0.0.1:8091/.well-known/jwks.json", jwks.URL())
	// Drop greet calls from one subject to cover the filtered outcome.
	cfg = replace(t, cfg, `ifExpr: 'metadata["mcp.tool"] == "greet"'`,
		`ifExpr: 'metadata["mcp.tool"] == "greet"'
    filterExpr: 'metadata["mcp.client"] != "filtered"'`)
	configPath := filepath.Join(runDir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(cfg), 0o600)) // #nosec G703 -- path inside the test directory.

	var logs bytes.Buffer
	cmd := exec.CommandContext(ctx, filepath.Join(binDir, "events-bridge")) // #nosec G204 -- binary built above.
	cmd.Env = append(os.Environ(), "EB_CONFIG_FILE_PATH="+configPath)
	cmd.Stdout, cmd.Stderr = &logs, &logs
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		require.NoError(t, cmd.Process.Signal(os.Interrupt))
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			t.Error("bridge did not stop after interrupt")
		}
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err != nil {
			return false
		}
		return conn.Close() == nil
	}, 30*time.Second, 100*time.Millisecond)

	token := func(sub string, expires time.Duration, roles ...string) string {
		value, err := jwks.CreateValidToken(jwtgo.MapClaims{
			"iss": "events-bridge-dev", "aud": "events-bridge", "sub": sub,
			"exp": time.Now().Add(expires).Unix(), "roles": roles,
		})
		require.NoError(t, err)
		return value
	}
	connect := func(value string) (*mcp.ClientSession, error) {
		client := mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "1"}, nil)
		return client.Connect(ctx, &mcp.StreamableClientTransport{
			Endpoint:             "http://" + address + "/mcp",
			HTTPClient:           &http.Client{Transport: bearer{value}, Timeout: 30 * time.Second},
			DisableStandaloneSSE: true,
		}, nil)
	}
	session := func(t *testing.T, sub string, roles ...string) *mcp.ClientSession {
		t.Helper()
		s, err := connect(token(sub, time.Hour, roles...))
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	names := func(t *testing.T, s *mcp.ClientSession) []string {
		t.Helper()
		list, err := s.ListTools(ctx, nil)
		require.NoError(t, err)
		out := []string{}
		for _, tool := range list.Tools {
			out = append(out, tool.Name)
		}
		return out
	}
	call := func(t *testing.T, s *mcp.ClientSession, name string, args map[string]any) (string, bool) {
		t.Helper()
		res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		require.NoError(t, err)
		require.Len(t, res.Content, 1)
		text, ok := res.Content[0].(*mcp.TextContent)
		require.True(t, ok)
		return text.Text, res.IsError
	}

	t.Run("tools follow roles", func(t *testing.T) {
		require.Equal(t, []string{"greet"}, names(t, session(t, "r", "reader")))
		require.Equal(t, []string{"reverse"}, names(t, session(t, "w", "writer")))
		require.ElementsMatch(t, []string{"greet", "reverse"}, names(t, session(t, "rw", "reader", "writer")))
		require.Empty(t, names(t, session(t, "none")))
	})
	t.Run("calls run the routed runner", func(t *testing.T) {
		s := session(t, "rw", "reader", "writer")
		text, failed := call(t, s, "greet", map[string]any{"name": "Ada"})
		require.False(t, failed, text)
		require.JSONEq(t, `{"message":"Hello, Ada!"}`, text)
		text, failed = call(t, s, "reverse", map[string]any{"text": "abc"})
		require.False(t, failed, text)
		require.JSONEq(t, `{"text":"cba"}`, text)
	})
	t.Run("errors", func(t *testing.T) {
		reader := session(t, "r", "reader")
		text, failed := call(t, reader, "greet", map[string]any{})
		require.True(t, failed)
		require.Equal(t, "invalid arguments", text)
		_, err := reader.CallTool(ctx, &mcp.CallToolParams{Name: "reverse", Arguments: map[string]any{"text": "a"}})
		require.ErrorContains(t, err, "unknown tool")
		text, failed = call(t, session(t, "filtered", "reader"), "greet", map[string]any{"name": "Ada"})
		require.True(t, failed)
		require.Equal(t, "request not processed", text)
	})
	t.Run("expired and missing tokens", func(t *testing.T) {
		_, err := connect(token("r", -time.Hour, "reader"))
		require.ErrorContains(t, err, "Unauthorized")
		_, err = connect("")
		require.ErrorContains(t, err, "Unauthorized")
	})
}

func replace(t *testing.T, text, old, value string) string {
	t.Helper()
	require.Equal(t, 1, strings.Count(text, old), "example config changed: %q", old)
	return strings.Replace(text, old, value, 1)
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

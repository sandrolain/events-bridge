package main

import (
	"context"
	"net/http"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestAllowIfNestedClaims(t *testing.T) {
	cfg := testConfig()
	cfg.Tools[0].AllowIf = `"reader" in claims.realm_access.roles`
	if err := validateTools(cfg); err != nil {
		t.Fatal(err)
	}
	s := &Source{cfg: cfg}
	for name, tc := range map[string]struct {
		claims map[string]any
		want   bool
	}{
		"role present":   {map[string]any{"realm_access": map[string]any{"roles": []any{"reader"}}}, true},
		"other role":     {map[string]any{"realm_access": map[string]any{"roles": []any{"writer"}}}, false},
		"missing parent": {map[string]any{}, false},
		"wrong type":     {map[string]any{"realm_access": "reader"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), claimsContextKey{}, tc.claims)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/mcp", nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := hasTool(t, s.forRequest(req), "read"); got != tc.want {
				t.Fatalf("tool listed = %v, want %v", got, tc.want)
			}
		})
	}
}

func hasTool(t *testing.T, server *mcp.Server, name string) bool {
	t.Helper()
	serverSide, clientSide := mcp.NewInMemoryTransports()
	session, err := server.Connect(t.Context(), serverSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(), clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	result, err := client.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range result.Tools {
		if tool.Name == name {
			return true
		}
	}
	return false
}

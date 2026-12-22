package main

import (
	"context"
	"net/http"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestToolListingIsPrivateAndOmitsAbsentOutputSchema(t *testing.T) {
	cfg := testConfig()
	cfg.Tools[0].AllowIf = `true`
	if err := validateTools(cfg); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(t.Context(), claimsContextKey{}, map[string]any{"sub": "test"})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/mcp", nil)
	if err != nil {
		t.Fatal(err)
	}
	serverSide, clientSide := mcp.NewInMemoryTransports()
	session, err := (&Source{cfg: cfg}).forRequest(req).Connect(t.Context(), serverSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(), clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	list, err := client.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if list.CacheScope != "private" {
		t.Errorf("cacheScope = %q, want private", list.CacheScope)
	}
	if len(list.Tools) != 1 || list.Tools[0].OutputSchema != nil {
		t.Fatalf("tools = %+v, want one tool without outputSchema", list.Tools)
	}
}

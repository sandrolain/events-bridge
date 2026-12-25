package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/workspace"
)

const eventPayloadEncoding = "base64"

type listArtifactsInput struct {
	Directory *string `json:"directory,omitempty" jsonschema:"event:// URI of the directory to list; omit to list the event root"`
}
type listArtifactsOutput struct {
	Paths []string `json:"paths" jsonschema:"event-scoped artifact URIs"`
}
type readArtifactInput struct {
	Path string `json:"path" jsonschema:"event-scoped artifact URI returned by list_event_files"`
}
type readArtifactOutput struct {
	Content string `json:"content"`
}
type readEventDataInput struct {
	URI string `json:"uri" jsonschema:"event-data:// URI of the original event payload"`
}
type readEventDataOutput struct {
	URI      string `json:"uri"`
	Encoding string `json:"encoding"`
	Data     string `json:"data" jsonschema:"base64-encoded exact event payload bytes"`
}
type readEventPayloadInput struct {
	URI string `json:"uri" jsonschema:"event-payload:// URI of the mutable pipeline payload"`
}
type readEventPayloadOutput struct {
	URI      string `json:"uri"`
	Encoding string `json:"encoding"`
	Data     string `json:"data" jsonschema:"base64-encoded current pipeline payload bytes"`
}
type writeEventPayloadInput struct {
	URI      string `json:"uri" jsonschema:"event-payload:// URI of the mutable pipeline payload"`
	Encoding string `json:"encoding" jsonschema:"base64"`
	Data     string `json:"data" jsonschema:"base64-encoded replacement payload bytes"`
}
type writeArtifactInput struct {
	Path    string `json:"path" jsonschema:"event-scoped artifact URI returned by list_event_files"`
	Content string `json:"content" jsonschema:"replacement UTF-8 text content"`
}
type writeArtifactOutput struct {
	Written bool `json:"written"`
}

func startWorkspaceMCP(w *workspace.Workspace, host, listenAddress string, disableLocalhostProtection bool, faults *connectors.FaultGuard) (string, string, func() error, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return "", "", nil, fmt.Errorf("create event MCP credential: %w", err)
	}
	token := base64.RawURLEncoding.EncodeToString(key[:])
	server := newWorkspaceMCPServer(w)
	// #nosec G102 -- container-to-host access requires the host gateway; the endpoint has a random bearer token and attempt lifetime.
	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		return "", "", nil, fmt.Errorf("listen for event MCP: %w", err)
	}
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		if err := listener.Close(); err != nil {
			return "", "", nil, errors.Join(fmt.Errorf("event MCP listener returned a non-TCP address"), err)
		}
		return "", "", nil, fmt.Errorf("event MCP listener returned a non-TCP address")
	}
	// Docker host-gateway forwarding may arrive on a loopback listener with a
	// non-loopback Host header; the outer bearer check still rejects requests.
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		MaxRequestBodyBytes:        4 << 20,
		DisableLocalhostProtection: disableLocalhostProtection,
	})
	protected := bearerHandler(token, handler)
	httpServer := &http.Server{Handler: protected, ReadHeaderTimeout: 5 * time.Second, MaxHeaderBytes: 16 << 10}
	serveDone := make(chan struct{})
	serveErr := make(chan error, 1)
	go func() {
		defer close(serveDone)
		defer faults.Recover("ACP event MCP server", func() { serveErr <- errors.New("ACP event MCP server panicked") })
		if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()
	var stopOnce sync.Once
	var stopErr error
	stop := func() error {
		stopOnce.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := httpServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				stopErr = err
			}
			select {
			case <-serveDone:
			case <-time.After(2 * time.Second):
			}
			select {
			case err := <-serveErr:
				stopErr = errors.Join(stopErr, err)
			default:
			}
		})
		return stopErr
	}
	return "http://" + host + ":" + fmt.Sprint(addr.Port) + "/mcp", token, stop, nil
}

func newWorkspaceMCPServer(w *workspace.Workspace) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "events-bridge-event-artifacts", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "list_event_files", Description: "List policy-visible snapshot files and available event payload artifacts as event-scoped URIs."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in listArtifactsInput) (*mcp.CallToolResult, listArtifactsOutput, error) {
			dir := ""
			if in.Directory != nil {
				dir = *in.Directory
			}
			if dir == "" {
				dir = w.VirtualRoot()
			}
			paths, err := w.ListFiles(dir)
			return nil, listArtifactsOutput{Paths: paths}, err
		})
	mcp.AddTool(server, &mcp.Tool{Name: "read_event_payload", Description: "Read the current mutable pipeline payload losslessly as base64-encoded bytes. Use write_event_payload to replace it."},
		func(_ context.Context, _ *mcp.CallToolRequest, in readEventPayloadInput) (*mcp.CallToolResult, readEventPayloadOutput, error) {
			data, err := w.ReadPayload(in.URI)
			if err != nil {
				return nil, readEventPayloadOutput{}, err
			}
			return nil, readEventPayloadOutput{URI: in.URI, Encoding: eventPayloadEncoding, Data: base64.StdEncoding.EncodeToString(data)}, nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "write_event_payload", Description: "Replace the current pipeline payload with base64-encoded bytes. Written bytes become data for subsequent runners."},
		func(_ context.Context, _ *mcp.CallToolRequest, in writeEventPayloadInput) (*mcp.CallToolResult, writeArtifactOutput, error) {
			if in.Encoding != eventPayloadEncoding {
				return nil, writeArtifactOutput{}, fmt.Errorf("unsupported event payload encoding %q; expected base64", in.Encoding)
			}
			if err := w.WritePayloadBase64(in.URI, in.Data); err != nil {
				return nil, writeArtifactOutput{}, err
			}
			return nil, writeArtifactOutput{Written: true}, nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "read_event_file", Description: "Read one UTF-8 text artifact using its event:// URI."},
		func(_ context.Context, _ *mcp.CallToolRequest, in readArtifactInput) (*mcp.CallToolResult, readArtifactOutput, error) {
			name, err := w.ResolveVirtualPath(in.Path)
			if err != nil {
				return nil, readArtifactOutput{}, err
			}
			data, err := w.ReadFile(name)
			if err == nil && !utf8.Valid(data) {
				err = fmt.Errorf("event artifact %q is not valid UTF-8 text", in.Path)
			}
			return nil, readArtifactOutput{Content: string(data)}, err
		})
	mcp.AddTool(server, &mcp.Tool{Name: "read_event_data", Description: "Read the original event payload losslessly as base64-encoded bytes. The event-data URI is read-only and is never part of the Git snapshot or patch."},
		func(_ context.Context, _ *mcp.CallToolRequest, in readEventDataInput) (*mcp.CallToolResult, readEventDataOutput, error) {
			data, err := w.ReadEventData(in.URI)
			if err != nil {
				return nil, readEventDataOutput{}, err
			}
			return nil, readEventDataOutput{
				URI:      in.URI,
				Encoding: eventPayloadEncoding,
				Data:     base64.StdEncoding.EncodeToString(data),
			}, nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "write_event_file", Description: "Create or replace one policy-authorized UTF-8 text artifact using its event:// URI."},
		func(_ context.Context, _ *mcp.CallToolRequest, in writeArtifactInput) (*mcp.CallToolResult, writeArtifactOutput, error) {
			name, err := w.ResolveVirtualPath(in.Path)
			if err != nil {
				return nil, writeArtifactOutput{}, err
			}
			if !utf8.ValidString(in.Content) {
				return nil, writeArtifactOutput{}, fmt.Errorf("event artifact content is not valid UTF-8 text")
			}
			if err := w.WriteFile(name, []byte(in.Content)); err != nil {
				return nil, writeArtifactOutput{}, err
			}
			return nil, writeArtifactOutput{Written: true}, nil
		})
	if w.HasEventData() {
		uri := w.EventDataURI()
		server.AddResource(&mcp.Resource{
			URI:         uri,
			Name:        "event_data",
			Title:       "Original event payload",
			Description: "Read-only original event payload bytes, kept separate from snapshot files.",
			MIMEType:    "application/octet-stream",
		}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			data, err := w.ReadEventData(req.Params.URI)
			if err != nil {
				return nil, err
			}
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{
				URI:      uri,
				MIMEType: "application/octet-stream",
				Blob:     data,
			}}}, nil
		})
	}

	return server
}

func bearerHandler(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(wr http.ResponseWriter, req *http.Request) {
		auth := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
		if !secrets.Equal(auth, token) {
			http.Error(wr, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(wr, req)
	})
}

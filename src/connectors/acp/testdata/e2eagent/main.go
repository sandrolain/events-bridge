package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	acp "github.com/coder/acp-go-sdk"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type fixtureAgent struct {
	acp.Agent
	conn      *acp.AgentSideConnection
	servers   []acp.McpServer
	sessionID acp.SessionId
}

func (a *fixtureAgent) Initialize(_ context.Context, req acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{
		ProtocolVersion:   req.ProtocolVersion,
		AgentCapabilities: acp.AgentCapabilities{McpCapabilities: acp.McpCapabilities{Http: true}},
	}, nil
}

func (a *fixtureAgent) NewSession(_ context.Context, req acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	a.servers = req.McpServers
	a.sessionID = "e2e-session"
	return acp.NewSessionResponse{SessionId: a.sessionID}, nil
}

func (a *fixtureAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	server := findHTTPServer(a.servers)
	if server == nil {
		return acp.PromptResponse{}, errors.New("ACP session did not receive an HTTP MCP server")
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "events-bridge-e2e-agent", Version: "1"}, nil)
	transport := &mcp.StreamableClientTransport{
		Endpoint:   server.Url,
		HTTPClient: &http.Client{Transport: headerTransport{headers: server.Headers}},
	}
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		return acp.PromptResponse{}, fmt.Errorf("connect to event MCP endpoint: %w", err)
	}
	defer session.Close()
	tools, err := session.ListTools(ctx, nil)
	if err != nil || len(tools.Tools) != 3 {
		return acp.PromptResponse{}, fmt.Errorf("list event MCP tools: got %d tools, err %v", len(tools.Tools), err)
	}
	listed, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "list_event_files", Arguments: map[string]any{}})
	if err != nil || listed.IsError {
		return acp.PromptResponse{}, fmt.Errorf("list event artifacts: err %v, isError %v", err, listed != nil && listed.IsError)
	}
	var listing struct {
		Paths []string `json:"paths"`
	}
	if err := decode(listed.StructuredContent, &listing); err != nil || len(listing.Paths) != 1 {
		return acp.PromptResponse{}, fmt.Errorf("decode event artifact listing: paths %v, err %v", listing.Paths, err)
	}
	read, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "read_event_file", Arguments: map[string]any{"path": listing.Paths[0]}})
	if err != nil || read.IsError {
		return acp.PromptResponse{}, fmt.Errorf("read event artifact: err %v, isError %v", err, read != nil && read.IsError)
	}
	var file struct {
		Content string `json:"content"`
	}
	if err := decode(read.StructuredContent, &file); err != nil || file.Content != "snapshot input\n" {
		return acp.PromptResponse{}, fmt.Errorf("read event artifact content %q: %v", file.Content, err)
	}
	denied, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "write_event_file", Arguments: map[string]any{"path": listing.Paths[0], "content": "unauthorized"}})
	if err != nil || !denied.IsError {
		return acp.PromptResponse{}, fmt.Errorf("write outside event policy was not denied: err %v, result %v", err, denied)
	}
	written, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "write_event_file", Arguments: map[string]any{"path": strings.TrimSuffix(listing.Paths[0], "input.txt") + "output.txt", "content": "changed through ACP and MCP\n"}})
	if err != nil || written.IsError {
		return acp.PromptResponse{}, fmt.Errorf("write authorized event artifact: err %v, isError %v", err, written != nil && written.IsError)
	}
	if _, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{Path: "/etc/passwd"}); err == nil {
		return acp.PromptResponse{}, errors.New("ACP filesystem callback unexpectedly succeeded")
	}
	if strings.Contains(promptText(req.Prompt), "cancel-fixture") {
		<-ctx.Done()
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
	}
	if err := a.conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: a.sessionID, Update: acp.UpdateAgentMessageText("E2E fixture read and wrote the event workspace")}); err != nil {
		return acp.PromptResponse{}, err
	}
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func (a *fixtureAgent) CloseSession(context.Context, acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}

type headerTransport struct {
	headers []acp.HttpHeader
}

func (t headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for _, header := range t.headers {
		clone.Header.Set(header.Name, header.Value)
	}
	return http.DefaultTransport.RoundTrip(clone)
}

func findHTTPServer(servers []acp.McpServer) *acp.McpServerHttpInline {
	for _, server := range servers {
		if server.Http != nil {
			return server.Http
		}
	}
	return nil
}

func decode(value any, out any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func promptText(blocks []acp.ContentBlock) string {
	var text strings.Builder
	for _, block := range blocks {
		if block.Text != nil {
			text.WriteString(block.Text.Text)
		}
	}
	return text.String()
}

func main() {
	agent := &fixtureAgent{}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	conn.SetLogger(nil)
	agent.conn = conn
	<-conn.Done()
}

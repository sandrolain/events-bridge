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
	if strings.Contains(promptText(req.Prompt), "caller-secret") {
		return acp.PromptResponse{}, errors.New("credential metadata reached the ACP prompt")
	}
	if strings.Contains(promptText(req.Prompt), "\uFFFD") {
		return acp.PromptResponse{}, errors.New("non-UTF-8 event data was converted into prompt text")
	}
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
	if err != nil || len(tools.Tools) != 6 {
		return acp.PromptResponse{}, fmt.Errorf("list event MCP tools: got %d tools, err %v", len(tools.Tools), err)
	}
	listed, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "list_event_files", Arguments: map[string]any{}})
	if err != nil || listed.IsError {
		return acp.PromptResponse{}, fmt.Errorf("list event artifacts: err %v, isError %v", err, listed != nil && listed.IsError)
	}
	var listing struct {
		Paths []string `json:"paths"`
	}
	if err := decode(listed.StructuredContent, &listing); err != nil || len(listing.Paths) < 2 || len(listing.Paths) > 3 {
		return acp.PromptResponse{}, fmt.Errorf("decode event artifact listing: paths %v, err %v", listing.Paths, err)
	}
	var fileURI, eventDataURI, eventPayloadURI string
	for _, path := range listing.Paths {
		switch {
		case strings.HasPrefix(path, "event-data://"):
			eventDataURI = path
		case strings.HasPrefix(path, "event-payload://"):
			eventPayloadURI = path
		case strings.HasPrefix(path, "event://"):
			fileURI = path
		}
	}
	if eventDataURI == "" || eventPayloadURI == "" || (fileURI != "") != (len(listing.Paths) == 3) {
		return acp.PromptResponse{}, fmt.Errorf("artifact listing omitted expected event payload URIs: %v", listing.Paths)
	}
	if fileURI != "" {
		read, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "read_event_file", Arguments: map[string]any{"path": fileURI}})
		if err != nil || read.IsError {
			return acp.PromptResponse{}, fmt.Errorf("read event artifact: err %v, isError %v", err, read != nil && read.IsError)
		}
		var file struct {
			Content string `json:"content"`
		}
		if err := decode(read.StructuredContent, &file); err != nil || file.Content != "snapshot input\n" {
			return acp.PromptResponse{}, fmt.Errorf("read event artifact content %q: %v", file.Content, err)
		}
	}
	var eventData struct {
		URI      string `json:"uri"`
		Encoding string `json:"encoding"`
		Data     string `json:"data"`
	}
	payload, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "read_event_data", Arguments: map[string]any{"uri": eventDataURI}})
	if err != nil || payload.IsError {
		return acp.PromptResponse{}, fmt.Errorf("read original event data: err %v, isError %v", err, payload != nil && payload.IsError)
	}
	if err := decode(payload.StructuredContent, &eventData); err != nil || eventData.URI != eventDataURI || eventData.Encoding != "base64" || eventData.Data != "AP+A" {
		return acp.PromptResponse{}, fmt.Errorf("event data payload = %+v: %v", eventData, err)
	}
	var currentPayload struct {
		URI      string `json:"uri"`
		Encoding string `json:"encoding"`
		Data     string `json:"data"`
	}
	readCurrent, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "read_event_payload", Arguments: map[string]any{"uri": eventPayloadURI}})
	if err != nil || readCurrent.IsError {
		return acp.PromptResponse{}, fmt.Errorf("read current pipeline payload: err %v, isError %v", err, readCurrent != nil && readCurrent.IsError)
	}
	if err := decode(readCurrent.StructuredContent, &currentPayload); err != nil || currentPayload.URI != eventPayloadURI || currentPayload.Encoding != "base64" || currentPayload.Data != "AP+A" {
		return acp.PromptResponse{}, fmt.Errorf("current pipeline payload = %+v: %v", currentPayload, err)
	}
	writtenPayload, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "write_event_payload", Arguments: map[string]any{"uri": eventPayloadURI, "encoding": "base64", "data": "dHJhbnNmb3JtZWQgcGF5bG9hZA=="}})
	if err != nil || writtenPayload.IsError {
		return acp.PromptResponse{}, fmt.Errorf("write current pipeline payload: err %v, isError %v", err, writtenPayload != nil && writtenPayload.IsError)
	}
	if fileURI != "" {
		denied, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "write_event_file", Arguments: map[string]any{"path": fileURI, "content": "unauthorized"}})
		if err != nil || !denied.IsError {
			return acp.PromptResponse{}, fmt.Errorf("write outside event policy was not denied: err %v, result %v", err, denied)
		}
		written, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "write_event_file", Arguments: map[string]any{"path": strings.TrimSuffix(fileURI, "input.txt") + "output.txt", "content": "changed through ACP and MCP\n"}})
		if err != nil || written.IsError {
			return acp.PromptResponse{}, fmt.Errorf("write authorized event artifact: err %v, isError %v", err, written != nil && written.IsError)
		}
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

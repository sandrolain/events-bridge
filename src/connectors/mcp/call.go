package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type callMessage struct {
	id, data []byte
	metadata map[string]string
	deadline time.Time
	once     sync.Once
	result   chan callSettlement
}

func (m *callMessage) GetID() []byte                           { return m.id }
func (m *callMessage) GetData() ([]byte, error)                { return m.data, nil }
func (m *callMessage) GetMetadata() (map[string]string, error) { return m.metadata, nil }
func (m *callMessage) GetRequestDeadline() (time.Time, bool)   { return m.deadline, true }

type callSettlement struct {
	reply  *message.Reply
	failed bool
	at     time.Time
}

func (m *callMessage) Ack(r *message.Reply) error {
	m.once.Do(func() { m.result <- callSettlement{reply: r, at: time.Now()} })
	return nil
}
func (m *callMessage) Nak() error {
	m.once.Do(func() { m.result <- callSettlement{failed: true, at: time.Now()} })
	return nil
}
func (m *callMessage) ReplyPreparationFailed(error) error { return m.Nak() }
func (s *Source) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true, Reply: true}
}
func toolResult(text string, failed bool) *mcp.CallToolResult {
	return &mcp.CallToolResult{IsError: failed, Content: []mcp.Content{&mcp.TextContent{Text: text}}}
}

const (
	outcomeClosed    = "closed"
	outcomeTimeout   = "timeout"
	outcomeFailed    = "failed"
	outcomeToolError = "tool_error"
)

func (s *Source) call(ctx context.Context, req *mcp.CallToolRequest, tool ToolConfig, client string) (result *mcp.CallToolResult) {
	defer s.Recover("MCP tool callback", func() { result = toolResult("internal server error", true) })
	start := time.Now()
	outcome := outcomeFailed
	defer func() {
		slog.Info("MCP call", "client", client, "tool", tool.Name, "outcome", outcome, "duration", time.Since(start))
	}()
	// A legacy JSON-RPC batch can start multiple calls in a single HTTP request.
	select {
	case s.callSem <- struct{}{}:
		defer func() { <-s.callSem }()
	default:
		outcome = "too_many_requests"
		return toolResult("too many requests", true)
	}
	ctx, cancel := context.WithDeadline(ctx, start.Add(s.cfg.Timeout))
	defer cancel()
	data := req.Params.Arguments
	if len(data) == 0 {
		data = []byte(`{}`)
	}
	var args any
	if decodeJSON(data, &args) != nil || tool.input.Validate(args) != nil {
		outcome = "invalid_arguments"
		return toolResult("invalid arguments", true)
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return toolResult("pipeline failed", true)
	}
	m := &callMessage{id: []byte(hex.EncodeToString(id)), data: data, metadata: map[string]string{"mcp.tool": tool.Name, "mcp.client": client}, deadline: start.Add(s.cfg.Timeout), result: make(chan callSettlement, 1)}
	if outcome = s.enqueueCall(ctx, message.NewRunnerMessage(m)); outcome != "" {
		return interruptedResult(outcome)
	}
	select {
	case settlement := <-m.result:
		if !settlement.at.Before(m.deadline) {
			outcome = outcomeTimeout
			result = interruptedResult(outcome)
		} else {
			result, outcome = settleCall(settlement, tool)
		}
	case <-ctx.Done():
		outcome = outcomeTimeout
		result = interruptedResult(outcome)
	case <-s.shutdown:
		outcome = outcomeClosed
		result = interruptedResult(outcome)
	}
	return result
}

// Register senders under the same lock that prevents new sends during Close.
func (s *Source) enqueueCall(ctx context.Context, msg *message.RunnerMessage) string {
	if ctx.Err() != nil {
		return outcomeTimeout
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return outcomeClosed
	}
	s.senders.Add(1)
	s.mu.Unlock()
	defer s.senders.Done()
	select {
	case s.messages <- msg:
		return ""
	case <-ctx.Done():
		return outcomeTimeout
	case <-s.shutdown:
		return outcomeClosed
	}
}

func interruptedResult(outcome string) *mcp.CallToolResult {
	if outcome == outcomeClosed {
		return toolResult("source closed", true)
	}
	return toolResult("request timed out", true)
}

func settleCall(settlement callSettlement, tool ToolConfig) (*mcp.CallToolResult, string) {
	if settlement.failed {
		return toolResult("pipeline failed", true), outcomeFailed
	}
	reply := settlement.reply
	if reply == nil {
		return toolResult("request not processed", true), "filtered"
	}
	body := reply.Data
	status := 0
	if reply.Response != nil {
		body = reply.Response.Body
		status = reply.Response.StatusCode
		if status < 200 || status > 599 {
			return toolResult("pipeline failed", true), outcomeFailed
		}
	} else {
		var err error
		status, _, err = message.ReplyStatus(reply.Metadata)
		if err != nil {
			return toolResult("pipeline failed", true), outcomeFailed
		}
	}
	var value any
	err := decodeJSON(body, &value)
	if status < 400 && tool.output != nil && (err != nil || tool.output.Validate(value) != nil) {
		return toolResult("pipeline failed", true), outcomeFailed
	}
	result := toolResult(string(body), status >= 400)
	if err == nil {
		result.StructuredContent = json.RawMessage(body)
	}
	if result.IsError {
		return result, outcomeToolError
	}
	return result, "success"
}

// Preserve JSON numbers during validation and reject trailing JSON values.
func decodeJSON(data []byte, value *any) error {
	if !json.Valid(data) {
		return errors.New("invalid JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return decoder.Decode(value)
}

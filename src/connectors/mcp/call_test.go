package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/message"
)

func startCalls(t *testing.T, timeout time.Duration, buffer int) (*Source, <-chan *message.RunnerMessage, *mcp.ClientSession) {
	s, ch, client, _ := startCallsWithToken(t, timeout, buffer, nil)
	return s, ch, client
}

func startCallsWithToken(t *testing.T, timeout time.Duration, buffer int, configure func(*SourceConfig)) (*Source, <-chan *message.RunnerMessage, *mcp.ClientSession, string) {
	t.Helper()
	jwks := jwtauth.SetupMockJWKSServer(t)
	t.Cleanup(jwks.Close)
	cfg := testConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.JWT.JWKsURL = jwks.URL()
	cfg.JWT.AllowedAlgorithms = []string{"RS256"}
	cfg.Timeout = timeout
	cfg.Tools = []ToolConfig{
		{Name: "read", AllowIf: "true", InputSchema: map[string]any{"type": "object", "required": []string{"id"}, "properties": map[string]any{"id": map[string]any{"type": "string"}}}},
		{Name: "write", AllowIf: "true", InputSchema: map[string]any{"type": "object"}, OutputSchema: map[string]any{"type": "object", "required": []string{"ok"}}},
	}
	if configure != nil {
		configure(cfg)
	}
	raw, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := raw.(*Source)
	t.Cleanup(func() { _ = s.Close() })
	ch, err := s.Produce(t.Context(), buffer)
	if err != nil {
		t.Fatal(err)
	}
	token, err := jwks.CreateValidToken(jwt.MapClaims{"iss": "issuer", "aud": "aud", "sub": "client-42", "exp": time.Now().Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint:   "http://" + s.listener.Addr().String() + "/mcp",
		HTTPClient: &http.Client{Transport: bearerTransport{token}}, DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return s, ch, client, token
}

type callAnswer struct {
	result *mcp.CallToolResult
	err    error
}

func invoke(ctx context.Context, client *mcp.ClientSession, tool string, args any) <-chan callAnswer {
	done := make(chan callAnswer, 1)
	go func() {
		result, err := client.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
		done <- callAnswer{result, err}
	}()
	return done
}

func receiveCall(t *testing.T, ch <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case m := <-ch:
		if m == nil {
			t.Fatal("message channel closed")
		}
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no pipeline message")
		return nil
	}
}

func answer(t *testing.T, done <-chan callAnswer) callAnswer {
	t.Helper()
	select {
	case a := <-done:
		return a
	case <-time.After(5 * time.Second):
		t.Fatal("call did not finish")
		return callAnswer{}
	}
}

func assertAnswer(t *testing.T, done <-chan callAnswer, want string, failed, structured bool) {
	t.Helper()
	a := answer(t, done)
	if a.err != nil || a.result == nil {
		t.Fatalf("call: %v", a.err)
	}
	r := a.result
	if structured {
		got, err := json.Marshal(r.StructuredContent)
		if err != nil || string(got) != want {
			t.Fatalf("structured content: %s, want %s (%v)", got, want, err)
		}
	}
	if r.IsError != failed || len(r.Content) != 1 || r.Content[0].(*mcp.TextContent).Text != want || (r.StructuredContent != nil) != structured {
		t.Fatalf("unexpected result: %+v, content: %v", r, r.Content)
	}
}

func TestCallSettlement(t *testing.T) {
	s, ch, client := startCalls(t, 3*time.Second, 0)
	if c := s.SettlementCapabilities(); !c.Ack || !c.Nak || !c.Reply {
		t.Fatal(c)
	}
	for _, tc := range []struct {
		name, tool, want   string
		reply              *message.Reply
		settle             func(message.SourceMessage) error
		failed, structured bool
	}{
		{name: "object", tool: "read", want: `{"total":10}`, reply: &message.Reply{Data: []byte(`{"total":10}`)}, structured: true},
		{name: "text", tool: "read", want: "plain", reply: &message.Reply{Data: []byte("plain")}},
		{name: "runner failure metadata", tool: "read", want: "ok", reply: &message.Reply{Data: []byte("ok"), Metadata: map[string]string{"failure": "yes"}}},
		{name: "status error", tool: "read", want: "missing", reply: &message.Reply{Data: []byte("missing"), Metadata: map[string]string{"status": "404"}}, failed: true},
		{name: "invalid status", tool: "read", want: "pipeline failed", reply: &message.Reply{Metadata: map[string]string{"status": "oops"}}, failed: true},
		{name: "explicit response", tool: "read", want: "body", reply: &message.Reply{Data: []byte("ignored"), Metadata: map[string]string{"status": "oops"}, Response: &message.Response{StatusCode: 201, Body: []byte("body")}}},
		{name: "explicit error", tool: "read", want: "denied", reply: &message.Reply{Response: &message.Response{StatusCode: 503, Body: []byte("denied")}}, failed: true},
		{name: "invalid response", tool: "read", want: "pipeline failed", reply: &message.Reply{Response: &message.Response{StatusCode: 100}}, failed: true},
		{name: "filtered", tool: "read", want: "request not processed", failed: true},
		{name: "nak", tool: "read", want: "pipeline failed", settle: func(m message.SourceMessage) error { return m.Nak() }, failed: true},
		{name: "preparation failure", tool: "read", want: "pipeline failed", settle: func(m message.SourceMessage) error {
			return m.(message.ReplyPreparationFailureHandler).ReplyPreparationFailed(errors.New("secret"))
		}, failed: true},
		{name: "valid output", tool: "write", want: `{"ok":true}`, reply: &message.Reply{Data: []byte(`{"ok":true}`)}, structured: true},
		{name: "output mismatch", tool: "write", want: "pipeline failed", reply: &message.Reply{Data: []byte(`{}`)}, failed: true},
		{name: "non-json output", tool: "write", want: "pipeline failed", reply: &message.Reply{Data: []byte("plain")}, failed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := invoke(t.Context(), client, tc.tool, map[string]any{"id": "42"})
			m := receiveCall(t, ch).GetOriginal()
			meta, err := m.GetMetadata()
			if err != nil || meta["mcp.tool"] != tc.tool || meta["mcp.client"] != "client-42" {
				t.Fatalf("metadata: %v %v", meta, err)
			}
			data, err := m.GetData()
			if err != nil || string(data) != `{"id":"42"}` {
				t.Fatalf("data: %s %v", data, err)
			}
			deadline, ok := m.(message.RequestDeadlineProvider).GetRequestDeadline()
			if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > s.cfg.Timeout {
				t.Fatalf("deadline: %v", deadline)
			}
			if tc.settle != nil {
				err = tc.settle(m)
			} else {
				err = m.Ack(tc.reply)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Nak(); err != nil {
				t.Fatal(err)
			}
			assertAnswer(t, done, tc.want, tc.failed, tc.structured)
		})
	}
}

func TestCallInvalidAndAbsentArguments(t *testing.T) {
	_, ch, client := startCalls(t, 3*time.Second, 1)
	for _, args := range []any{nil, map[string]any{}, map[string]any{"id": 123}} {
		assertAnswer(t, invoke(t.Context(), client, "read", args), "invalid arguments", true, false)
		select {
		case m := <-ch:
			t.Fatalf("invalid call produced %v", m)
		default:
		}
	}
	done := invoke(t.Context(), client, "write", nil)
	m := receiveCall(t, ch).GetOriginal()
	data, err := m.GetData()
	if err != nil || string(data) != "{}" {
		t.Fatalf("absent arguments: %q %v", data, err)
	}
	if err := m.Ack(&message.Reply{Data: []byte(`{"ok":true}`)}); err != nil {
		t.Fatal(err)
	}
	assertAnswer(t, done, `{"ok":true}`, false, true)
}

func TestConcurrentCalls(t *testing.T) {
	_, ch, client := startCalls(t, 3*time.Second, 0)
	const count = 8
	answers := make([]<-chan callAnswer, count)
	for i := range answers {
		answers[i] = invoke(t.Context(), client, "read", map[string]any{"id": fmt.Sprint(i)})
	}
	ids := map[string]bool{}
	pending := make([]message.SourceMessage, 0, count)
	for range count {
		m := receiveCall(t, ch).GetOriginal()
		id := string(m.GetID())
		if id == "" || ids[id] {
			t.Fatalf("duplicate ID: %q", id)
		}
		ids[id] = true
		pending = append(pending, m)
	}
	for _, m := range pending {
		data, err := m.GetData()
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Ack(&message.Reply{Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	for i, done := range answers {
		assertAnswer(t, done, fmt.Sprintf(`{"id":"%d"}`, i), false, true)
	}
}

func TestCallTimeoutAndLateSettlement(t *testing.T) {
	_, ch, client := startCalls(t, 300*time.Millisecond, 0)
	done := invoke(t.Context(), client, "read", map[string]any{"id": "42"})
	m := receiveCall(t, ch).GetOriginal()
	assertAnswer(t, done, "request timed out", true, false)
	if err := m.Ack(&message.Reply{}); err != nil {
		t.Fatal(err)
	}
	if err := m.Nak(); err != nil {
		t.Fatal(err)
	}
	assertAnswer(t, invoke(t.Context(), client, "read", map[string]any{"id": "42"}), "request timed out", true, false)
}

func TestCloseQueuedAndWaitingCalls(t *testing.T) {
	s, ch, client := startCalls(t, 3*time.Second, 0)
	waiting := invoke(t.Context(), client, "read", map[string]any{"id": "waiting"})
	m := receiveCall(t, ch).GetOriginal()
	queued := invoke(t.Context(), client, "read", map[string]any{"id": "queued"})
	deadline := time.Now().Add(time.Second)
	for !hasBlockedEnqueue() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !hasBlockedEnqueue() {
		t.Fatal("second request did not reach server")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertAnswer(t, waiting, "source closed", true, false)
	assertAnswer(t, queued, "source closed", true, false)
	if _, ok := <-ch; ok {
		t.Fatal("channel still open")
	}
	if err := m.Nak(); err != nil {
		t.Fatal(err)
	}
}

func TestCallClientDisconnect(t *testing.T) {
	s, ch, client := startCalls(t, 3*time.Second, 0)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := invoke(ctx, client, "read", map[string]any{"id": "42"})
	m := receiveCall(t, ch).GetOriginal()
	cancel()
	if a := answer(t, done); a.err == nil && (a.result == nil || !a.result.IsError) {
		t.Fatal("canceled call succeeded")
	}
	waitFor(t, func() bool { return len(s.sem) == 0 && len(s.callSem) == 0 })
	if err := m.Ack(&message.Reply{}); err != nil {
		t.Fatal(err)
	}
	queuedCtx, cancelQueued := context.WithCancel(t.Context())
	defer cancelQueued()
	queued := invoke(queuedCtx, client, "read", map[string]any{"id": "queued"})
	waitFor(t, hasBlockedEnqueue)
	cancelQueued()
	answer(t, queued)
	waitFor(t, func() bool { return len(s.sem) == 0 && len(s.callSem) == 0 })
	select {
	case <-ch:
		t.Fatal("canceled call enqueued")
	default:
	}
}

func hasBlockedEnqueue() bool {
	stack := make([]byte, 1<<20)
	n := runtime.Stack(stack, true)
	for _, g := range strings.Split(string(stack[:n]), "\n\n") {
		if strings.Contains(g, "[select]") && strings.Contains(g, ".(*Source).enqueueCall(") {
			return true
		}
	}
	return false
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	until := time.Now().Add(time.Second)
	for !condition() && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if !condition() {
		t.Fatal("server condition did not occur")
	}
}

type callLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *callLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *callLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCallOutcomeLogs(t *testing.T) {
	logs := &callLogBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	s, ch, client, token := startCallsWithToken(t, 500*time.Millisecond, 0, nil)
	assertAnswer(t, invoke(t.Context(), client, "read", nil), "invalid arguments", true, false)
	for _, tc := range []struct {
		settle func(message.SourceMessage) error
		want   string
		failed bool
	}{
		{func(m message.SourceMessage) error { return m.Ack(nil) }, "request not processed", true},
		{func(m message.SourceMessage) error { return m.Nak() }, "pipeline failed", true},
		{func(m message.SourceMessage) error {
			return m.Ack(&message.Reply{Data: []byte("private-result"), Metadata: map[string]string{"status": "400"}})
		}, "private-result", true},
		{func(m message.SourceMessage) error { return m.Ack(&message.Reply{Data: []byte("private-result")}) }, "private-result", false},
	} {
		done := invoke(t.Context(), client, "read", map[string]any{"id": "private-argument"})
		if err := tc.settle(receiveCall(t, ch).GetOriginal()); err != nil {
			t.Fatal(err)
		}
		assertAnswer(t, done, tc.want, tc.failed, false)
	}
	assertAnswer(t, invoke(t.Context(), client, "read", map[string]any{"id": "private-argument"}), "request timed out", true, false)
	done := invoke(t.Context(), client, "read", map[string]any{"id": "private-argument"})
	receiveCall(t, ch)
	// Shutdown waits for a spare client connection longer than this test's
	// timeout, then Close forces it: not a failure of what is checked here.
	if err := s.Close(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	assertAnswer(t, done, "source closed", true, false)
	if strings.Contains(logs.String(), "private-") || strings.Contains(logs.String(), token) {
		t.Fatal("sensitive values in logs")
	}
	seen := map[string]int{}
	for _, line := range strings.Split(logs.String(), "\n") {
		if !strings.Contains(line, "msg=\"MCP call\"") {
			continue
		}
		if !strings.Contains(line, "client=client-42 tool=read") || !strings.Contains(line, "duration=") || strings.Contains(line, "private-") {
			t.Fatalf("invalid call log: %s", line)
		}
		for _, outcome := range []string{"invalid_arguments", "filtered", "failed", "tool_error", "success", "timeout", "closed"} {
			if strings.Contains(line, "outcome="+outcome+" ") {
				seen[outcome]++
			}
		}
	}
	for _, outcome := range []string{"invalid_arguments", "filtered", "failed", "tool_error", "success", "timeout", "closed"} {
		if seen[outcome] != 1 {
			t.Errorf("outcome %s logged %d times", outcome, seen[outcome])
		}
	}
}

func TestBatchConcurrencyLimit(t *testing.T) {
	s, ch, _, token := startCallsWithToken(t, 3*time.Second, 2, func(c *SourceConfig) { c.MaxConcurrentRequests = 1 })
	body := `[{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read","arguments":{"id":"1"}}},{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"read","arguments":{"id":"2"}}}]`
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+s.listener.Addr().String()+"/mcp", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", "2025-03-26")
	done := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		done <- err
	}()
	select {
	case first := <-ch:
		select {
		case <-ch:
			t.Fatal("batch exceeded one in-flight call")
		case <-time.After(150 * time.Millisecond):
		}
		if err := first.GetOriginal().Ack(&message.Reply{Data: []byte("{}")}); err != nil {
			t.Fatal(err)
		}
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		return
	case <-time.After(time.Second):
		t.Fatal("batch did not progress")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("batch did not finish")
	}
}

func TestExactInputNumbers(t *testing.T) {
	_, ch, c, _ := startCallsWithToken(t, time.Second, 1, func(cfg *SourceConfig) {
		cfg.Tools[0].InputSchema = map[string]any{"type": "object", "properties": map[string]any{"id": map[string]any{"type": "integer"}}}
	})
	done := invoke(t.Context(), c, "read", json.RawMessage(`{"id":1.0000000000000000001}`))
	select {
	case <-ch:
		t.Fatal("fractional integer entered pipeline")
	case a := <-done:
		if a.err != nil || !a.result.IsError {
			t.Fatalf("expected invalid arguments: %+v", a)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no result")
	}
}

func TestExactOutputNumbers(t *testing.T) {
	tool := ToolConfig{OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}}}
	var err error
	tool.output, err = parseSchema(tool.OutputSchema)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := settleCall(callSettlement{reply: &message.Reply{Data: []byte(`{"n":1.0000000000000000001}`)}}, tool)
	if !r.IsError {
		t.Error("fractional result accepted as integer")
	}
	r, _ = settleCall(callSettlement{reply: &message.Reply{Data: []byte(`{"n":9007199254740993}`)}}, tool)
	b, err := json.Marshal(r.StructuredContent)
	if err != nil || string(b) != `{"n":9007199254740993}` {
		t.Fatalf("precision lost: %s", b)
	}
}

func TestNonObjectStructuredResults(t *testing.T) {
	for typ, body := range map[string]string{"array": "[1,2]", "number": "123", "string": "\"value\"", "boolean": "false", "null": "null"} {
		t.Run(typ, func(t *testing.T) {
			schema, err := parseSchema(map[string]any{"type": typ})
			if err != nil {
				t.Fatal(err)
			}
			r, _ := settleCall(callSettlement{reply: &message.Reply{Data: []byte(body)}}, ToolConfig{output: schema})
			b, err := json.Marshal(r.StructuredContent)
			if r.IsError || r.StructuredContent == nil || err != nil || string(b) != body {
				t.Fatalf("structured result: %s, %v", b, r)
			}
		})
	}
}

func TestLateSettlementDeadlineRace(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)
	for range 10 {
		s := &Source{cfg: &SourceConfig{Timeout: 10 * time.Millisecond}, callSem: make(chan struct{}, 1), messages: make(chan *message.RunnerMessage), shutdown: make(chan struct{})}
		schema, err := parseSchema(map[string]any{"type": "object"})
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan *mcp.CallToolResult, 1)
		go func() {
			result <- s.call(t.Context(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{}}, ToolConfig{input: schema}, "client")
		}()
		m := receiveCall(t, s.messages).GetOriginal()
		deadline, _ := m.(message.RequestDeadlineProvider).GetRequestDeadline()
		for time.Now().Before(deadline) {
		}
		if err := m.Ack(&message.Reply{Data: []byte("{}")}); err != nil {
			t.Fatal(err)
		}
		if r := <-result; !r.IsError {
			t.Fatal("late settlement succeeded")
		}
	}
}

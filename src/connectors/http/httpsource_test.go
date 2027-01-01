package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func TestHTTPSourceJWTFromFile(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/jwks.json"
	set := map[string]any{"keys": []any{map[string]string{"kid": "http-key", "kty": "RSA", "alg": "RS256", "use": "sig", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString([]byte{1, 0, 1})}}}
	data, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	source := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/jwt", "jwt": map[string]any{"enabled": true, "jwksFile": path, "jwksRefreshInterval": "1h", "tokenMetadataKey": "authorization", "tokenPrefix": "Bearer ", "issuer": "test-issuer", "audience": "test-audience", "allowedAlgorithms": []string{"RS256"}}})
	stream, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	makeToken := func(kid string) string {
		token := jwtgo.NewWithClaims(jwtgo.SigningMethodRS256, jwtgo.MapClaims{"iss": "test-issuer", "aud": "test-audience", "exp": time.Now().Add(time.Hour).Unix()})
		token.Header["kid"] = kid
		value, signErr := token.SignedString(key)
		if signErr != nil {
			t.Fatal(signErr)
		}
		return value
	}
	send := func(token string) *http.Response {
		req, reqErr := http.NewRequest(http.MethodPost, "http://"+source.listener.Addr().String()+"/jwt", bytes.NewReader([]byte("{}")))
		if reqErr != nil {
			t.Fatal(reqErr)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		response, requestErr := http.DefaultClient.Do(req)
		if requestErr != nil {
			t.Fatal(requestErr)
		}
		return response
	}
	bad := send(makeToken("wrong-key"))
	bad.Body.Close()
	if bad.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad JWT status = %d, want 401", bad.StatusCode)
	}
	// The source holds the response until the message is settled, so consume it concurrently.
	acked := make(chan error, 1)
	go func() {
		select {
		case msg := <-stream:
			acked <- msg.GetOriginal().Ack(nil)
		case <-time.After(time.Second):
			acked <- fmt.Errorf("authenticated request was not emitted")
		}
	}()
	good := send(makeToken("http-key"))
	defer good.Body.Close()
	if err := <-acked; err != nil {
		t.Fatal(err)
	}
	if good.StatusCode != http.StatusOK && good.StatusCode != http.StatusAccepted {
		t.Fatalf("valid JWT status = %d, want success", good.StatusCode)
	}
}

const (
	httpTestAddr           = "127.0.0.1:0"
	httpErrUnexpected      = "unexpected error: %v"
	httpErrUnexpectedClose = "unexpected error on close: %v"
	httpErrFailedDial      = "failed to dial: %v"
	httpErrConnClose       = "error closing connection: %v"
	httpErrWriteConn       = "failed to write to connection: %v"
)

func TestSourceSettlementCapabilities(t *testing.T) {
	got := (&HTTPSource{}).SettlementCapabilities()
	if !got.Ack || !got.Nak || !got.Reply {
		t.Fatalf("SettlementCapabilities() = %+v, want ACK, NAK, and reply support", got)
	}
}

func TestNewSource(t *testing.T) {
	cfg := mustParseSourceConfig(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	if src == nil {
		t.Fatal("expected non-nil source")
	}
}

func TestNewSourceResolvesHTTPAuthSecrets(t *testing.T) {
	secretFile := t.TempDir() + "/token"
	if err := os.WriteFile(secretFile, []byte("file-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HTTP_TEST_USERNAME", "env-user")
	t.Setenv("HTTP_TEST_PASSWORD", "env-password")
	t.Setenv("HTTP_TEST_TOKEN", "env-token")
	t.Setenv("HTTP_TEST_TOKEN_EMPTY", "")

	cfg := mustParseSourceConfig(t, map[string]any{"address": httpTestAddr, "auth": map[string]any{
		"enabled": true, "type": "bearer",
		"username": "env:HTTP_TEST_USERNAME", "password": "literal-password",
		"tokens": []string{"file:" + secretFile, "env:HTTP_TEST_TOKEN", "literal-token"},
	}})
	source, err := NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if source == nil {
		t.Fatal("expected non-nil source")
	}
	if cfg.Auth.Username != "env-user" || cfg.Auth.Password != "literal-password" || len(cfg.Auth.Tokens) != 3 || cfg.Auth.Tokens[0] != "file-token" || cfg.Auth.Tokens[1] != "env-token" || cfg.Auth.Tokens[2] != "literal-token" {
		t.Fatal("HTTP authentication credentials were not resolved as expected")
	}

	cfg = mustParseSourceConfig(t, map[string]any{"address": httpTestAddr, "auth": map[string]any{"enabled": true, "type": "bearer", "tokens": []string{"env:HTTP_TEST_TOKEN_EMPTY"}}})
	if _, err := NewSource(cfg); err == nil || !strings.Contains(err.Error(), "auth.tokens[0]") {
		t.Fatalf("empty token reference error = %v, want field name", err)
	}

	httpSource := &HTTPSource{cfg: &SourceConfig{Auth: AuthConfig{Tokens: []string{""}}}}
	if httpSource.isValidToken("") {
		t.Fatal("empty token authenticated")
	}
}

func TestHTTPSourceProduceAndClose(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	ch, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	if ch == nil {
		t.Fatal("expected non-nil channel")
	}
	if err := httpSrc.Close(); err != nil {
		t.Fatalf(httpErrUnexpectedClose, err)
	}
	if _, ok := <-ch; ok {
		t.Fatal("output channel remains open after Close")
	}
}

// countGoroutines leaves out the cleaner that each fasthttp server starts. It ends by itself, but only
// at its next wake-up, up to 10 seconds after the server stops.
func countGoroutines() int {
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	count := 0
	for stack := range strings.SplitSeq(string(stacks), "\n\n") {
		if !strings.Contains(stack, "fasthttp.(*workerPool).Start") {
			count++
		}
	}
	return count
}

func TestHTTPSourceCanRestartAfterClose(t *testing.T) {
	baseline := countGoroutines()
	for i := 0; i < 3; i++ {
		source := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/cycle"})
		stream, err := source.Produce(context.Background(), 0)
		require.NoError(t, err)
		require.NotNil(t, stream)
		require.NoError(t, source.Close())
		require.NoError(t, source.Close())
	}
	require.Eventually(t, func() bool {
		return countGoroutines() <= baseline+1
	}, time.Second, 10*time.Millisecond)
}

func TestHTTPSourceSnapshotsSelectedRequestFieldsAndUsesExplicitResponse(t *testing.T) {
	source := mustNewHTTPSource(t, map[string]any{
		"address":        httpTestAddr,
		"requestHeaders": []string{"Content-Type", "X-Feature"},
	})
	stream, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	type result struct {
		status int
		header http.Header
		body   []byte
		err    error
	}
	done := make(chan result, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+source.listener.Addr().String()+"/hook?tag=one&tag=two", bytes.NewReader([]byte{0, 1, 2}))
		req.Header.Add("Content-Type", "application/octet-stream")
		req.Header.Add("X-Feature", "first")
		req.Header.Add("X-Feature", "second")
		req.Header.Set("Authorization", "Bearer secret")
		req.Header.Set("X-Request-ID", "request-1")
		response, requestErr := http.DefaultClient.Do(req)
		if requestErr != nil {
			done <- result{err: requestErr}
			return
		}
		defer response.Body.Close()
		body, readErr := io.ReadAll(response.Body)
		done <- result{status: response.StatusCode, header: response.Header, body: body, err: readErr}
	}()

	var msg *message.RunnerMessage
	select {
	case msg = <-stream:
	case <-time.After(time.Second):
		t.Fatal("HTTP request did not enqueue an event")
	}
	request := msg.GetHTTPRequest()
	if request.Method != http.MethodPost || request.Path != "/hook" || request.ID == nil || string(request.ID) != "request-1" {
		t.Fatalf("unexpected request snapshot: %#v", request)
	}
	if got := request.Query["tag"]; len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("query values = %#v, want both repeated values", got)
	}
	if got := request.Headers["x-feature"]; len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Fatalf("selected header values = %#v", got)
	}
	if _, exists := request.Headers["authorization"]; exists {
		t.Fatal("unselected authorization header crossed the typed request boundary")
	}
	if err := msg.GetOriginal().Ack(&message.Reply{Response: &message.Response{
		StatusCode: http.StatusUnprocessableEntity,
		Headers:    map[string][]string{"Content-Type": {"application/json"}, "Set-Cookie": {"a=1", "b=2"}},
		Body:       []byte{3, 0, 4},
	}}); err != nil {
		t.Fatal(err)
	}
	response := <-done
	if response.err != nil {
		t.Fatal(response.err)
	}
	if response.status != http.StatusUnprocessableEntity || response.header.Get("Content-Type") != "application/json" || len(response.header.Values("Set-Cookie")) != 2 || !bytes.Equal(response.body, []byte{3, 0, 4}) {
		t.Fatalf("response = %d, headers %#v, body %v", response.status, response.header, response.body)
	}
}

func TestProcessExplicitHTTPResponseSuppressesBodyAndRejectsInvalidHeaders(t *testing.T) {
	source := &HTTPSource{slog: slog.Default()}
	for _, status := range []int{http.StatusNoContent, http.StatusResetContent, http.StatusNotModified} {
		ctx := &fasthttp.RequestCtx{}
		ctx.Init(fasthttp.AcquireRequest(), nil, nil)
		source.processExplicitHTTPResponse(ctx, &message.Response{
			StatusCode: status,
			Headers:    map[string][]string{"X-Result": {"done"}},
			Body:       []byte("must be suppressed"),
		})
		if ctx.Response.StatusCode() != status || len(ctx.Response.Body()) != 0 {
			t.Fatalf("%d response status/body = %d/%q", status, ctx.Response.StatusCode(), ctx.Response.Body())
		}
	}

	ctx := &fasthttp.RequestCtx{}
	ctx.Init(fasthttp.AcquireRequest(), nil, nil)
	ctx.Response.Reset()
	source.processExplicitHTTPResponse(ctx, &message.Response{
		StatusCode: http.StatusOK,
		Headers:    map[string][]string{"X-Bad\r\nInjected": {"value"}},
		Body:       []byte("ignored"),
	})
	if ctx.Response.StatusCode() != http.StatusBadGateway || len(ctx.Response.Body()) != 0 {
		t.Fatalf("invalid header response status/body = %d/%q", ctx.Response.StatusCode(), ctx.Response.Body())
	}

	ctx.Response.Reset()
	source.processExplicitHTTPResponse(ctx, &message.Response{
		StatusCode: http.StatusOK,
		Headers:    map[string][]string{"Content-Length": {"1"}},
	})
	if ctx.Response.StatusCode() != http.StatusBadGateway {
		t.Fatalf("transport-managed response header status = %d, want %d", ctx.Response.StatusCode(), http.StatusBadGateway)
	}
}

func TestHTTPSourceReplyPreparationFailureIsTerminal(t *testing.T) {
	req := fasthttp.AcquireRequest()
	req.Header.Set("X-Request-ID", "reply-error-1")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	done := make(chan message.ResponseStatus, 1)
	done <- message.ResponseStatusError
	source := &HTTPSource{slog: slog.Default(), cfg: &SourceConfig{Timeout: time.Second}}
	source.processResponse(ctx, done, nil)
	if ctx.Response.StatusCode() != http.StatusInternalServerError || string(ctx.Response.Header.Peek("X-Request-ID")) != "reply-error-1" || len(ctx.Response.Body()) != 0 {
		t.Fatalf("reply preparation failure response = %d, request ID %q, body %q", ctx.Response.StatusCode(), ctx.Response.Header.Peek("X-Request-ID"), ctx.Response.Body())
	}
}

func TestHTTPSourceRejectsProduceAfterClose(t *testing.T) {
	source := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr})
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if stream, err := source.Produce(context.Background(), 1); err == nil || stream != nil || source.listener != nil {
		t.Fatalf("Produce after Close returned stream %v, error %v, listener %v", stream, err, source.listener)
	}
}

func TestAwaitResponseKeepsQueuedResultDuringShutdown(t *testing.T) {
	shutdown := make(chan struct{})
	close(shutdown)
	for range 100 {
		reply := make(chan *message.Reply, 1)
		want := &message.Reply{Data: []byte("processed")}
		reply <- want
		got, _, timedOut, stopped := awaitResponse(time.Second, nil, reply, shutdown)
		if got != want || timedOut || stopped {
			t.Fatal("shutdown discarded a queued reply")
		}
		for _, wantStatus := range []message.ResponseStatus{message.ResponseStatusAck, message.ResponseStatusNak} {
			done := make(chan message.ResponseStatus, 1)
			done <- wantStatus
			_, status, timedOut, stopped := awaitResponse(time.Second, done, nil, shutdown)
			if status == nil || *status != wantStatus || timedOut || stopped {
				t.Fatalf("shutdown discarded a queued status: %v", wantStatus)
			}
		}
	}
}

func TestAwaitResponsePrefersReplyToStatus(t *testing.T) {
	for range 100 {
		msg := &HTTPMessage{
			done:  make(chan message.ResponseStatus, 1),
			reply: make(chan *message.Reply, 1),
		}
		want := &message.Reply{Data: []byte("processed")}
		if err := msg.Ack(want); err != nil {
			t.Fatal(err)
		}
		got, status, timedOut, stopped := awaitResponse(time.Second, msg.done, msg.reply, nil)
		if got != want || status != nil || timedOut || stopped {
			t.Fatalf("reply was discarded: reply %v, status %v, timed out %t, stopped %t", got, status, timedOut, stopped)
		}
	}
}

func TestHTTPSourceCloseUnblocksInFlightRequest(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	ch, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}

	responseDone := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", bytes.NewBufferString("event"))
		req.Header.Set("X-Request-ID", "shutdown-1")
		response, requestErr := http.DefaultClient.Do(req)
		if requestErr != nil {
			responseDone <- requestErr
			return
		}
		defer response.Body.Close()
		body, readErr := io.ReadAll(response.Body)
		if readErr != nil {
			responseDone <- readErr
			return
		}
		if response.StatusCode != http.StatusServiceUnavailable || response.Header.Get("X-Request-ID") != "shutdown-1" || len(body) != 0 {
			responseDone <- fmt.Errorf("HTTP response = %d, request ID %q, body %q", response.StatusCode, response.Header.Get("X-Request-ID"), body)
			return
		}
		responseDone <- nil
	}()

	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("HTTP request did not enqueue an event")
	}
	if err := httpSrc.Close(); err != nil {
		t.Fatalf(httpErrUnexpectedClose, err)
	}
	select {
	case err := <-responseDone:
		if err != nil {
			t.Fatalf("in-flight HTTP request error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight HTTP request remained blocked during Close")
	}
	if _, ok := <-ch; ok {
		t.Fatal("output channel remains open after in-flight handler exits")
	}
}

func TestHTTPSourceCloseUnblocksSendToFullQueue(t *testing.T) {
	httpSrc := &HTTPSource{
		c:            make(chan *message.RunnerMessage, 1),
		shutdownDone: make(chan struct{}),
	}
	httpSrc.c <- message.NewRunnerMessage(nil)
	started := make(chan struct{})
	result := make(chan bool, 1)
	go func() {
		close(started)
		result <- httpSrc.enqueueMessage(message.NewRunnerMessage(nil))
	}()
	<-started
	httpSrc.stopHandlerAdmission()
	select {
	case queued := <-result:
		if queued {
			t.Fatal("enqueueMessage() accepted an event after source shutdown")
		}
	case <-time.After(time.Second):
		t.Fatal("enqueueMessage() remained blocked on a full queue after shutdown")
	}
}

func TestHTTPSourceProduceErrorOnListen(t *testing.T) {
	// Use an invalid address to force net.Listen to fail
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": "invalid:address", "method": "POST", "path": "/test"})
	if _, err := httpSrc.Produce(context.Background(), 1); err == nil {
		t.Fatal("expected error from Produce with invalid address")
	}
}

func TestHTTPSourceProduceMethodNotAllowed(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	ch, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	conn, err := net.Dial("tcp", httpSrc.listener.Addr().String())
	if err != nil {
		t.Fatalf(httpErrFailedDial, err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf(httpErrConnClose, err)
		}
	}()
	if _, err = conn.Write([]byte("GET /test HTTP/1.1\r\nHost: localhost\r\n\r\n")); err != nil {
		t.Fatalf(httpErrWriteConn, err)
	}
	time.Sleep(10 * time.Millisecond)
	_ = ch
	if err := httpSrc.Close(); err != nil {
		t.Fatalf(httpErrUnexpectedClose, err)
	}
}

func TestHTTPSourceProducePathNotFound(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	ch, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	conn, err := net.Dial("tcp", httpSrc.listener.Addr().String())
	if err != nil {
		t.Fatalf(httpErrFailedDial, err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf(httpErrConnClose, err)
		}
	}()
	if _, err = conn.Write([]byte("POST /wrong HTTP/1.1\r\nHost: localhost\r\n\r\n")); err != nil {
		t.Fatalf(httpErrWriteConn, err)
	}
	time.Sleep(10 * time.Millisecond)
	_ = ch
	if err := httpSrc.Close(); err != nil {
		t.Fatalf(httpErrUnexpectedClose, err)
	}
}

func TestHTTPSourceProduceTimeout(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test", "timeout": "200ms"})
	_, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()
	req, err := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Request-ID", "timeout-1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP request failed: %v", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusGatewayTimeout || response.Header.Get("X-Request-ID") != "timeout-1" || len(body) != 0 {
		t.Fatalf("timeout response = %d, request ID %q, body %q", response.StatusCode, response.Header.Get("X-Request-ID"), body)
	}
}

func TestHTTPSourceContainsReplyAfterDeadline(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "timeout": "100ms"})
	stream, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()
	responseDone := make(chan *http.Response, 1)
	requestErr := make(chan error, 1)
	go func() {
		response, err := http.Post("http://"+httpSrc.listener.Addr().String()+"/test", "text/plain", bytes.NewBufferString("event"))
		if err != nil {
			requestErr <- err
			return
		}
		responseDone <- response
	}()

	var msg *message.RunnerMessage
	select {
	case msg = <-stream:
	case <-time.After(time.Second):
		t.Fatal("HTTP request did not enqueue an event")
	}
	select {
	case err := <-requestErr:
		t.Fatal(err)
	case response := <-responseDone:
		defer response.Body.Close()
		if response.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("late runner response status = %d, want %d", response.StatusCode, http.StatusGatewayTimeout)
		}
	case <-time.After(time.Second):
		t.Fatal("request did not finish at its deadline")
	}
	if err := msg.GetOriginal().Ack(&message.Reply{Response: &message.Response{StatusCode: http.StatusOK, Body: []byte("late")}}); err != nil {
		t.Fatalf("late ACK failed: %v", err)
	}
}

func TestHTTPSourceMethodNotAllowedIncludesAllowHeader(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	if _, err := httpSrc.Produce(context.Background(), 1); err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()
	response, err := http.Get("http://" + httpSrc.listener.Addr().String() + "/test")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed || response.Header.Get("Allow") != http.MethodPost {
		t.Fatalf("method response = %d, Allow %q", response.StatusCode, response.Header.Get("Allow"))
	}
}

func TestHTTPSourceRoutesRejectBeforeEmittingEvents(t *testing.T) {
	source := mustNewHTTPSource(t, map[string]any{
		"address": httpTestAddr,
		"routes": []map[string]any{
			{"method": "GET", "path": "/items/{id}"},
			{"method": "POST", "path": "/items/{id}"},
		},
	})
	stream, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	response, err := http.Get("http://" + source.listener.Addr().String() + "/missing")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown path response = %d, want 404", response.StatusCode)
	}

	request, err := http.NewRequest(http.MethodPut, "http://"+source.listener.Addr().String()+"/items/42?view=full", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed || response.Header.Get("Allow") != "GET, POST" {
		t.Fatalf("known path response = %d, Allow %q; want 405 and GET, POST", response.StatusCode, response.Header.Get("Allow"))
	}

	select {
	case msg := <-stream:
		t.Fatalf("rejected request emitted event %#v", msg)
	default:
	}
}

func TestHTTPSourceRoutesAdmitWildcardPath(t *testing.T) {
	source := mustNewHTTPSource(t, map[string]any{
		"address": httpTestAddr,
		"routes":  []map[string]any{{"method": "POST", "path": "/items/{id}"}},
	})
	stream, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	responseDone := make(chan *http.Response, 1)
	requestErrors := make(chan error, 1)
	go func() {
		response, err := http.Post("http://"+source.listener.Addr().String()+"/items/42?view=full", "text/plain", strings.NewReader("item"))
		if err != nil {
			requestErrors <- err
			return
		}
		responseDone <- response
	}()

	select {
	case msg := <-stream:
		if err := msg.GetOriginal().Ack(&message.Reply{Response: &message.Response{StatusCode: http.StatusNoContent}}); err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("admitted wildcard route did not emit an event")
	}
	select {
	case err := <-requestErrors:
		t.Fatal(err)
	case response := <-responseDone:
		response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			t.Fatalf("admitted request response = %d, want 204", response.StatusCode)
		}
	case <-time.After(time.Second):
		t.Fatal("admitted request did not receive its reply")
	}
}

func TestNewSourceRejectsInvalidOrMixedRoutes(t *testing.T) {
	for name, options := range map[string]map[string]any{
		"mixed legacy and routes": {"address": httpTestAddr, "method": "GET", "routes": []map[string]any{{"method": "GET", "path": "/items"}}},
		"duplicate rule":          {"address": httpTestAddr, "routes": []map[string]any{{"method": "GET", "path": "/items"}, {"method": "GET", "path": "/items"}}},
		"conflicting patterns":    {"address": httpTestAddr, "routes": []map[string]any{{"method": "GET", "path": "/items/{id}"}, {"method": "POST", "path": "/items/{name}"}}},
		"query in pattern":        {"address": httpTestAddr, "routes": []map[string]any{{"method": "GET", "path": "/items?view=full"}}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := mustParseSourceConfig(t, options)
			if _, err := NewSource(cfg); err == nil {
				t.Fatal("NewSource() succeeded, want configuration error")
			}
		})
	}
}

func TestHTTPSourceLimitsActualRequestAndResponseBytes(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{
		"address":          httpTestAddr,
		"method":           "POST",
		"maxBodyBytes":     4,
		"maxResponseBytes": 8,
	})
	stream, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()

	requestDone := make(chan int, 1)
	go func() {
		response, requestErr := http.Post("http://"+httpSrc.listener.Addr().String()+"/test", "application/octet-stream", bytes.NewReader([]byte("12345")))
		if requestErr != nil {
			requestDone <- 0
			return
		}
		defer response.Body.Close()
		requestDone <- response.StatusCode
	}()
	select {
	case status := <-requestDone:
		if status != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized request status = %d, want %d", status, http.StatusRequestEntityTooLarge)
		}
	case <-time.After(time.Second):
		t.Fatal("oversized request did not receive a response")
	}
	select {
	case <-stream:
		t.Fatal("oversized request entered the pipeline")
	default:
	}

	ctx := &fasthttp.RequestCtx{}
	ctx.Init(fasthttp.AcquireRequest(), nil, nil)
	httpSrc.processExplicitHTTPResponse(ctx, &message.Response{StatusCode: http.StatusOK, Body: []byte("123456789")})
	if ctx.Response.StatusCode() != http.StatusBadGateway || len(ctx.Response.Body()) != 0 {
		t.Fatalf("oversized response = %d, body %q", ctx.Response.StatusCode(), ctx.Response.Body())
	}
}

func TestHTTPSourceLimitsRequestHeaderBytes(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "maxHeaderBytes": 1024})
	stream, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()
	request, err := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Large", strings.Repeat("a", 2048))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("oversized header request failed before response: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 400 {
		t.Fatalf("oversized header status = %d, want client error", response.StatusCode)
	}
	select {
	case <-stream:
		t.Fatal("oversized header request entered the pipeline")
	default:
	}
}

func TestHTTPSourceReturnsServiceUnavailableWhenSaturated(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{
		"address":               httpTestAddr,
		"timeout":               "2s",
		"maxConcurrentRequests": 1,
	})
	stream, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()
	firstResponse := make(chan *http.Response, 1)
	firstErr := make(chan error, 1)
	go func() {
		request, _ := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", bytes.NewBufferString("first"))
		request.Header.Set("X-Request-ID", "first")
		response, requestErr := http.DefaultClient.Do(request)
		if requestErr != nil {
			firstErr <- requestErr
			return
		}
		firstResponse <- response
	}()

	var first *message.RunnerMessage
	select {
	case first = <-stream:
	case err := <-firstErr:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("first request did not enter the pipeline")
	}
	secondRequest, _ := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", bytes.NewBufferString("second"))
	secondRequest.Header.Set("X-Request-ID", "saturated")
	secondResponse, err := http.DefaultClient.Do(secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer secondResponse.Body.Close()
	if secondResponse.StatusCode != http.StatusServiceUnavailable || secondResponse.Header.Get("X-Request-ID") != "saturated" {
		t.Fatalf("saturated response = %d, request ID %q", secondResponse.StatusCode, secondResponse.Header.Get("X-Request-ID"))
	}
	if err := first.GetOriginal().Ack(nil); err != nil {
		t.Fatal(err)
	}
	select {
	case response := <-firstResponse:
		defer response.Body.Close()
		if response.StatusCode != http.StatusAccepted {
			t.Fatalf("first request response = %d, want %d", response.StatusCode, http.StatusAccepted)
		}
	case err := <-firstErr:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("first request did not finish after ACK")
	}
}

func TestHTTPSourceRateLimitReturnsTooManyRequests(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{
		"address": httpTestAddr,
		"rateLimit": map[string]any{
			"enabled":           true,
			"requestsPerSecond": 1,
			"burst":             1,
		},
	})
	metrics := &httpRequestMetricsCapture{
		outcomes:   make(chan string, 4),
		saturation: make(chan string, 4),
	}
	stream, err := httpSrc.Produce(telemetry.WithRequestMetricsObserver(context.Background(), metrics), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}
	defer httpSrc.Close()
	firstResponse := make(chan *http.Response, 1)
	firstErr := make(chan error, 1)
	go func() {
		request, _ := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", bytes.NewBufferString("first"))
		response, requestErr := http.DefaultClient.Do(request)
		if requestErr != nil {
			firstErr <- requestErr
			return
		}
		firstResponse <- response
	}()
	var first *message.RunnerMessage
	select {
	case first = <-stream:
	case err := <-firstErr:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("first request did not enter the pipeline")
	}
	secondRequest, _ := http.NewRequest(http.MethodPost, "http://"+httpSrc.listener.Addr().String()+"/test", nil)
	secondRequest.Header.Set("X-Request-ID", "rate-limited")
	secondResponse, err := http.DefaultClient.Do(secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer secondResponse.Body.Close()
	if secondResponse.StatusCode != http.StatusTooManyRequests || secondResponse.Header.Get("X-Request-ID") != "rate-limited" {
		t.Fatalf("rate-limit response = %d, request ID %q", secondResponse.StatusCode, secondResponse.Header.Get("X-Request-ID"))
	}
	if err := first.GetOriginal().Ack(nil); err != nil {
		t.Fatal(err)
	}
	select {
	case response := <-firstResponse:
		defer response.Body.Close()
		if response.StatusCode != http.StatusAccepted {
			t.Fatalf("first request response = %d, want %d", response.StatusCode, http.StatusAccepted)
		}
	case err := <-firstErr:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("first request did not finish after ACK")
	}
	if got := <-metrics.outcomes; got != "rate_limited" {
		t.Fatalf("first HTTP outcome metric = %q, want rate_limited", got)
	}
	if got := <-metrics.outcomes; got != "success" {
		t.Fatalf("second HTTP outcome metric = %q, want success", got)
	}
	if got := <-metrics.saturation; got != "rate_limited" {
		t.Fatalf("HTTP saturation metric = %q, want rate_limited", got)
	}
}

type httpRequestMetricsCapture struct {
	outcomes   chan string
	saturation chan string
}

func (*httpRequestMetricsCapture) Enabled() bool                             { return false }
func (*httpRequestMetricsCapture) ShutdownTimeout() time.Duration            { return time.Second }
func (*httpRequestMetricsCapture) RunnerCall(int, string, time.Duration)     {}
func (*httpRequestMetricsCapture) RunnerInFlight(int, string, int64)         {}
func (*httpRequestMetricsCapture) RunnerOutcome(int, string, string)         {}
func (*httpRequestMetricsCapture) PipelineDuration(string, time.Duration)    {}
func (*httpRequestMetricsCapture) Settlement(string, string, string, string) {}
func (*httpRequestMetricsCapture) HTTPRequestQueue(time.Duration)            {}
func (m *httpRequestMetricsCapture) HTTPRequestOutcome(outcome string) {
	m.outcomes <- outcome
}
func (m *httpRequestMetricsCapture) HTTPRequestSaturation(reason string) {
	m.saturation <- reason
}

func TestExtractMultipartFilesEnforcesAggregateLimit(t *testing.T) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for _, name := range []string{"one.txt", "two.txt"} {
		part, err := writer.CreateFormFile("file", name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write([]byte("123456")); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetContentType(writer.FormDataContentType())
	req.SetBody(body.Bytes())
	if files, err := extractMultipartFiles(req, 10); err == nil || files != nil {
		t.Fatalf("aggregate multipart limit returned files=%v, error=%v", files, err)
	}
}

func mustParseSourceConfig(t *testing.T, opts map[string]any) *SourceConfig {
	t.Helper()
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(opts, cfg); err != nil {
		t.Fatalf("failed to parse source config: %v", err)
	}
	return cfg
}

func mustNewHTTPSource(t *testing.T, opts map[string]any) *HTTPSource {
	cfg := mustParseSourceConfig(t, opts)
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	httpSrc, ok := src.(*HTTPSource)
	if !ok {
		t.Fatalf("expected *HTTPSource type, got %T", src)
	}
	return httpSrc
}

func TestExtractMetadataJoinsRepeatedHeadersWithCommaSpace(t *testing.T) {
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("GET")
	ctx.Request.SetRequestURI("/items")
	ctx.Request.Header.Add("X-Tag", "alpha")
	ctx.Request.Header.Add("X-Tag", "beta")
	ctx.Request.Header.Add("Set-Cookie", "a=1")
	ctx.Request.Header.Add("Set-Cookie", "b=2")

	metadata := (&HTTPSource{}).extractMetadata(ctx)

	if got := metadata["x-tag"]; got != "alpha, beta" {
		t.Fatalf("x-tag = %q, want %q", got, "alpha, beta")
	}
	if _, ok := metadata["set-cookie"]; ok {
		t.Fatalf("set-cookie must not be joined into metadata, got %q", metadata["set-cookie"])
	}
}

func TestHTTPSourcePanicResponds500AndReportsFault(t *testing.T) {
	source := &HTTPSource{admission: make(chan struct{}, 1)}
	faults := make(chan error, 1)
	source.SetFaultHandler(func(err error) { faults <- err })
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.SetRequestURI("/")

	source.handleRequest(ctx)

	if got := ctx.Response.StatusCode(); got != fasthttp.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", got)
	}
	select {
	case <-faults:
	case <-time.After(time.Second):
		t.Fatal("panic was not reported")
	}
}

type failedHTTPListener struct{ err error }

func (l failedHTTPListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failedHTTPListener) Close() error              { return nil }
func (l failedHTTPListener) Addr() net.Addr            { return &net.TCPAddr{} }

func TestHTTPSourceServeFailureReportsFault(t *testing.T) {
	want := fmt.Errorf("listener failed")
	source := &HTTPSource{server: &fasthttp.Server{}, slog: slog.Default()}
	faults := make(chan error, 1)
	source.SetFaultHandler(func(err error) { faults <- err })
	source.serveHTTP(failedHTTPListener{err: want})

	select {
	case <-faults:
	case <-time.After(time.Second):
		t.Fatal("serve failure was not reported")
	}
}

package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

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
		reply := make(chan *message.ReplyData, 1)
		want := &message.ReplyData{Data: []byte("processed")}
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

func TestHTTPSourceCloseUnblocksInFlightRequest(t *testing.T) {
	httpSrc := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "method": "POST", "path": "/test"})
	ch, err := httpSrc.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf(httpErrUnexpected, err)
	}

	responseDone := make(chan error, 1)
	go func() {
		response, requestErr := http.Post("http://"+httpSrc.listener.Addr().String()+"/test", "text/plain", bytes.NewBufferString("event"))
		if requestErr != nil {
			responseDone <- requestErr
			return
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable {
			responseDone <- fmt.Errorf("HTTP status = %d, want %d", response.StatusCode, http.StatusServiceUnavailable)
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
	if _, err = conn.Write([]byte("POST /test HTTP/1.1\r\nHost: localhost\r\n\r\n")); err != nil {
		t.Fatalf(httpErrWriteConn, err)
	}
	time.Sleep(500 * time.Millisecond)
	_ = ch
	if err := httpSrc.Close(); err != nil {
		t.Fatalf(httpErrUnexpectedClose, err)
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

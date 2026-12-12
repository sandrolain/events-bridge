package main

import (
	"strings"
	"testing"

	"github.com/sandrolain/events-bridge/src/internal/tracetest"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/valyala/fasthttp"
)

func newHTTPMessageWithCtx(ctx *fasthttp.RequestCtx) *HTTPMessage {
	// Extract metadata from headers
	metadata := make(map[string]string)
	for key, value := range ctx.Request.Header.All() {
		k := string(key)
		existing := metadata[k]
		if existing != "" {
			metadata[k] = existing + ", " + string(value)
		} else {
			metadata[k] = string(value)
		}
	}

	return &HTTPMessage{
		request: snapshotHTTPRequest(ctx, []string{"foo", "bar", "traceparent", "tracestate"}),
		trace: map[string]string{
			"traceparent": string(ctx.Request.Header.Peek("traceparent")),
			"tracestate":  string(ctx.Request.Header.Peek("tracestate")),
		},
		done:     make(chan message.ResponseStatus, 1),
		metadata: metadata,
	}
}

func TestHTTPMessageGetID(t *testing.T) {
	req := fasthttp.AcquireRequest()
	req.Header.Set("X-Request-ID", "test-id")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	msg := newHTTPMessageWithCtx(ctx)
	id := msg.GetID()
	if string(id) != "test-id" {
		t.Errorf("expected 'test-id', got '%s'", string(id))
	}
}

func TestHTTPMessageW3CTraceContext(t *testing.T) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	req.Header.Set("tracestate", "vendor=value")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	got := newHTTPMessageWithCtx(ctx).W3CTraceContext()
	if got["traceparent"] == "" || got["tracestate"] != "vendor=value" {
		t.Fatalf("unexpected W3C context: %#v", got)
	}

	badReq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(badReq)
	badReq.Header.Set("traceparent", "malformed")
	badReq.Header.Set("tracestate", "bad state")
	badCtx := &fasthttp.RequestCtx{}
	badCtx.Init(badReq, nil, nil)
	tracetest.AssertCarrierRoundTrip(t, newHTTPMessageWithCtx(ctx), newHTTPMessageWithCtx(badCtx))
}

func TestHTTPMessageGetMetadata(t *testing.T) {
	req := fasthttp.AcquireRequest()
	req.Header.Set("Foo", "bar")
	req.Header.Add("Foo", "baz")
	req.Header.Set("Bar", "qux")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	msg := newHTTPMessageWithCtx(ctx)
	meta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Validate Foo header has both "bar" and "baz"
	fooValsRaw := meta["Foo"]
	var fooVals []string
	if fooValsRaw != "" {
		for _, v := range strings.Split(fooValsRaw, ",") {
			v = strings.TrimSpace(v)
			if v != "" {
				fooVals = append(fooVals, v)
			}
		}
	}
	if len(fooVals) != 2 {
		t.Fatalf("unexpected Foo values count: %v", fooVals)
	}
	hasBar := false
	hasBaz := false
	for _, v := range fooVals {
		if v == "bar" {
			hasBar = true
		}
		if v == "baz" {
			hasBaz = true
		}
	}
	if !hasBar || !hasBaz {
		t.Fatalf("missing Foo values: %v", fooVals)
	}

	// Validate Bar header has single "qux"
	barValsRaw := meta["Bar"]
	var barVals []string
	if barValsRaw != "" {
		for _, v := range strings.Split(barValsRaw, ",") {
			v = strings.TrimSpace(v)
			if v != "" {
				barVals = append(barVals, v)
			}
		}
	}
	if len(barVals) != 1 || barVals[0] != "qux" {
		t.Fatalf("unexpected Bar values: %v", barVals)
	}
}

func TestHTTPMessageGetData(t *testing.T) {
	req := fasthttp.AcquireRequest()
	req.SetBody([]byte("payload"))
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	msg := newHTTPMessageWithCtx(ctx)
	data, err := msg.GetData()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(data) != "payload" {
		t.Errorf("expected 'payload', got '%s'", string(data))
	}
}

func TestHTTPMessageAckNak(t *testing.T) {
	req := fasthttp.AcquireRequest()
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	msg := newHTTPMessageWithCtx(ctx)
	go func() {
		if err := msg.Ack(nil); err != nil {
			t.Errorf("Ack error: %v", err)
		}
	}()
	if <-msg.done != message.ResponseStatusAck {
		t.Error("expected statusAck")
	}
	go func() {
		if err := msg.Nak(); err != nil {
			t.Errorf("Nak error: %v", err)
		}
	}()
	if <-msg.done != message.ResponseStatusNak {
		t.Error("expected statusNak")
	}
}

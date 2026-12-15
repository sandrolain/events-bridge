package main

import (
	"testing"

	"github.com/valyala/fasthttp"

	"github.com/sandrolain/events-bridge/src/message"
)

func TestProcessReplyPayloadNeverCopiesMetadataToHeaders(t *testing.T) {
	s := &HTTPSource{cfg: &SourceConfig{}}
	ctx := &fasthttp.RequestCtx{}
	s.processReply(ctx, &message.ReplyData{
		Data: []byte("ok"),
		Metadata: map[string]string{
			"Authorization":  "Bearer secret",
			"Content-Length": "999",
			"eb-status":      "500",
		},
	})
	if got := ctx.Response.StatusCode(); got != fasthttp.StatusOK {
		t.Fatalf("status = %d, want 200", got)
	}
	if got := string(ctx.Response.Body()); got != "ok" {
		t.Fatalf("body = %q, want ok", got)
	}
	if v := ctx.Response.Header.Peek("Authorization"); len(v) != 0 {
		t.Fatalf("Authorization reflected in response: %q", v)
	}
	if v := ctx.Response.Header.Peek("Content-Length"); string(v) == "999" {
		t.Fatal("metadata Content-Length applied to response")
	}
}

func TestProcessReplyEmptyPayloadIsNoContent(t *testing.T) {
	s := &HTTPSource{cfg: &SourceConfig{}}
	ctx := &fasthttp.RequestCtx{}
	s.processReply(ctx, &message.ReplyData{})
	if got := ctx.Response.StatusCode(); got != fasthttp.StatusNoContent {
		t.Fatalf("status = %d, want 204", got)
	}
}

func TestProcessReplyUsesNeutralReplyStatus(t *testing.T) {
	s := &HTTPSource{cfg: &SourceConfig{}}
	ctx := &fasthttp.RequestCtx{}
	s.processReply(ctx, &message.ReplyData{Data: []byte("created"), Metadata: map[string]string{"status": "201"}})
	if got := ctx.Response.StatusCode(); got != fasthttp.StatusCreated {
		t.Fatalf("status = %d, want 201", got)
	}
	ctx = &fasthttp.RequestCtx{}
	s.processReply(ctx, &message.ReplyData{Data: []byte("x"), Metadata: map[string]string{"status": "42"}})
	if got := ctx.Response.StatusCode(); got != fasthttp.StatusBadGateway {
		t.Fatalf("invalid reply.status gave %d, want 502", got)
	}
}

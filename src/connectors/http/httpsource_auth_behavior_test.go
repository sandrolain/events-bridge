package main

import (
	"encoding/base64"
	"log/slog"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

func TestAuthenticateBasicRequestCredentials(t *testing.T) {
	source := &HTTPSource{cfg: &SourceConfig{Auth: AuthConfig{Username: "worker", Password: "secret"}}}
	for _, tc := range []struct {
		name   string
		header string
		want   bool
	}{
		{name: "missing", want: false},
		{name: "wrong scheme", header: "Bearer token", want: false},
		{name: "malformed base64", header: "Basic !", want: false},
		{name: "missing separator", header: "Basic " + base64.StdEncoding.EncodeToString([]byte("workersecret")), want: false},
		{name: "wrong password", header: "Basic " + base64.StdEncoding.EncodeToString([]byte("worker:wrong")), want: false},
		{name: "valid", header: "Basic " + base64.StdEncoding.EncodeToString([]byte("worker:secret")), want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ctx fasthttp.RequestCtx
			if tc.header != "" {
				ctx.Request.Header.Set("Authorization", tc.header)
			}
			if got := source.authenticateBasic(&ctx); got != tc.want {
				t.Fatalf("authenticateBasic() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestHTTPHandleRequestRejectsMissingAndIncorrectBasicCredentials(t *testing.T) {
	for _, header := range []string{"", "Basic " + base64.StdEncoding.EncodeToString([]byte("worker:wrong"))} {
		source := &HTTPSource{
			cfg:  &SourceConfig{Auth: AuthConfig{Enabled: true, Type: "basic", Username: "worker", Password: "secret"}, Timeout: time.Second},
			slog: slog.Default(), admission: make(chan struct{}, 1), shutdownDone: make(chan struct{}),
		}
		ctx := &fasthttp.RequestCtx{}
		ctx.Request.Header.SetMethod("POST")
		ctx.Request.SetRequestURI("/")
		if header != "" {
			ctx.Request.Header.Set("Authorization", header)
		}
		source.handleRequest(ctx)
		if got := ctx.Response.StatusCode(); got != fasthttp.StatusUnauthorized {
			t.Fatalf("header %q returned status %d, want 401", header, got)
		}
		if got := string(ctx.Response.Header.Peek("WWW-Authenticate")); got != `Basic realm="Events Bridge"` {
			t.Fatalf("challenge = %q", got)
		}
	}
}

func TestHTTPHandleRequestEnforcesMethodPathAndBodyLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cfg    SourceConfig
		method string
		path   string
		body   string
		status int
	}{
		{name: "method", cfg: SourceConfig{Method: "GET", Path: "/expected", MaxBodyBytes: 64}, method: "POST", path: "/expected", status: fasthttp.StatusMethodNotAllowed},
		{name: "path", cfg: SourceConfig{Method: "GET", Path: "/expected", MaxBodyBytes: 64}, method: "GET", path: "/other", status: fasthttp.StatusNotFound},
		{name: "body limit", cfg: SourceConfig{Method: "POST", Path: "/expected", MaxBodyBytes: 3}, method: "POST", path: "/expected", body: "four", status: fasthttp.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &HTTPSource{cfg: &tc.cfg, slog: slog.Default(), admission: make(chan struct{}, 1), shutdownDone: make(chan struct{})}
			ctx := &fasthttp.RequestCtx{}
			ctx.Request.Header.SetMethod(tc.method)
			ctx.Request.SetRequestURI(tc.path)
			ctx.Request.SetBodyString(tc.body)
			source.handleRequest(ctx)
			if got := ctx.Response.StatusCode(); got != tc.status {
				t.Fatalf("status = %d, want %d", got, tc.status)
			}
			if tc.name == "method" && string(ctx.Response.Header.Peek("Allow")) != "GET" {
				t.Fatalf("Allow header = %q, want GET", ctx.Response.Header.Peek("Allow"))
			}
		})
	}
}

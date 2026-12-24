package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

type sensitiveAdapter struct{ message.SourceMessage }

func (sensitiveAdapter) SensitiveMetadataKeys() []string { return []string{"X-Custom-Token"} }

func TestHTTPRunnerDoesNotForwardCredentialsByDefault(t *testing.T) {
	credentials := []string{"Authorization", "proxy-authorization", "Cookie", "set-cookie", "X-Api-Key", "x-custom-token"}
	for _, test := range []struct {
		name    string
		options map[string]any
		want    bool
	}{
		{name: "default"},
		{name: "listed but not enabled", options: map[string]any{"forwardMetadata": append([]string{"keep"}, credentials...)}},
		{name: "enabled", options: map[string]any{"forwardSensitiveMetadata": true}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := make(chan http.Header, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got <- r.Header.Clone()
			}))
			defer server.Close()

			options := map[string]any{"method": "POST", "url": server.URL}
			for key, value := range test.options {
				options[key] = value
			}
			runner, err := NewRunner(mustParseRunnerConfig(t, options))
			if err != nil {
				t.Fatal(err)
			}
			metadata := map[string]string{"keep": "yes"}
			for _, name := range credentials {
				metadata[name] = "secret"
			}
			msg := message.NewRunnerMessage(sensitiveAdapter{testutil.NewAdapter(nil, metadata)})
			if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
				t.Fatal(err)
			}
			headers := <-got
			if headers.Get("keep") != "yes" {
				t.Error("ordinary metadata was not forwarded")
			}
			for _, name := range credentials {
				if present := headers.Get(name) != ""; present != test.want {
					t.Errorf("%s forwarded = %t, want %t", name, present, test.want)
				}
			}
		})
	}
}

func TestHTTPRunnerStopsAtContextDeadline(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)

	runner, err := NewRunner(mustParseRunnerConfig(t, map[string]any{"url": server.URL, "timeout": "5s"}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	err = runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter(nil, nil))))
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("Process error = %v, want a timeout", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("Process returned after %s, want the context deadline", elapsed)
	}
}

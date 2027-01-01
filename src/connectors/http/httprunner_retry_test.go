package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestHTTPRunnerRetryStatusCodes(t *testing.T) {
	for _, test := range []struct {
		name       string
		configured bool
		codes      any
		status     int
		permanent  bool
	}{
		{name: "option omitted is transient", status: http.StatusInternalServerError},
		{name: "single YAML numeric code", configured: true, codes: []any{429}, status: http.StatusTooManyRequests},
		{name: "range", configured: true, codes: []string{"500-599"}, status: http.StatusBadGateway},
		{name: "unlisted is permanent", configured: true, codes: []string{"429"}, status: http.StatusInternalServerError, permanent: true},
		{name: "empty list makes all errors permanent", configured: true, codes: []string{}, status: http.StatusBadGateway, permanent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(test.status) }))
			defer server.Close()
			opts := map[string]any{"url": server.URL, "timeout": "1s"}
			if test.configured {
				opts["retryStatusCodes"] = test.codes
			}
			runner, err := NewRunner(mustParseRunnerConfig(t, opts))
			if err != nil {
				t.Fatal(err)
			}
			msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), nil))
			err = runner.Process(context.Background(), message.NewRunnerInput(msg))
			if err == nil {
				t.Fatal("Process() error = nil, want status error")
			}
			if got := message.IsPermanent(err); got != test.permanent {
				t.Errorf("IsPermanent() = %t, want %t (error %q)", got, test.permanent, err)
			}
		})
	}
}

func TestHTTPRunnerRejectsInvalidRetryStatusCodes(t *testing.T) {
	for _, value := range []string{"299", "600", "500-499", "500-600", "500-599-599", "bad"} {
		t.Run(value, func(t *testing.T) {
			cfg := new(HTTPRunnerConfig)
			err := utils.ParseConfig(map[string]any{"url": "http://example.com", "retryStatusCodes": []string{value}}, cfg)
			if err == nil {
				t.Fatal("ParseConfig() error = nil, want invalid retry status error")
			}
			cfg = &HTTPRunnerConfig{URL: "http://example.com", RetryStatusCodes: []string{value}}
			if _, err := NewRunner(cfg); err == nil {
				t.Fatal("NewRunner() error = nil, want invalid retry status error")
			}
		})
	}
}

func TestHTTPRunnerRetryAfter(t *testing.T) {
	for _, test := range []struct {
		name      string
		header    func() string
		wantDelay bool
	}{
		{name: "integer seconds", header: func() string { return "3" }, wantDelay: true},
		{name: "HTTP date", header: func() string { return time.Now().Add(4 * time.Second).UTC().Format(http.TimeFormat) }, wantDelay: true},
		{name: "invalid", header: func() string { return "not a date" }},
		{name: "negative", header: func() string { return "-1" }},
		{name: "overflow", header: func() string { return "999999999999999999999999999999999999" }},
		{name: "past date", header: func() string { return time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", test.header())
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer server.Close()
			opts := map[string]any{"url": server.URL, "retryStatusCodes": []string{"429"}}
			runner, err := NewRunner(mustParseRunnerConfig(t, opts))
			if err != nil {
				t.Fatal(err)
			}
			err = runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter(nil, nil))))
			if err == nil || message.IsPermanent(err) {
				t.Fatalf("Process() error = %v, want transient status error", err)
			}
			delay, ok := message.RetryAfterDelay(err)
			if ok != test.wantDelay {
				t.Fatalf("RetryAfterDelay() present = %t, want %t", ok, test.wantDelay)
			}
			if test.name == "integer seconds" && delay != 3*time.Second {
				t.Errorf("retry delay = %s, want 3s", delay)
			}
			if test.name == "HTTP date" && (delay < 2*time.Second || delay > 4*time.Second) {
				t.Errorf("retry delay = %s, expected roughly 3s", delay)
			}
		})
	}
}

func TestHTTPRunnerOversizedResponsePermanentUnlessRetryStatus(t *testing.T) {
	for _, test := range []struct {
		name      string
		codes     []string
		permanent bool
	}{
		{name: "not listed", codes: []string{"429"}, permanent: true},
		{name: "listed", codes: []string{"500-599"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadGateway)
				_, _ = fmt.Fprint(w, strings.Repeat("x", testResponseLimit+1))
			}))
			defer server.Close()
			runner, err := NewRunner(mustParseRunnerConfig(t, map[string]any{"url": server.URL, "maxResponseBytes": testResponseLimit, "retryStatusCodes": test.codes}))
			if err != nil {
				t.Fatal(err)
			}
			err = runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter(nil, nil))))
			if err == nil || message.IsPermanent(err) != test.permanent {
				t.Fatalf("Process() error = %v, permanent = %t; want permanent=%t", err, message.IsPermanent(err), test.permanent)
			}
		})
	}
}

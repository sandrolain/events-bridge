package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/sandrolain/events-bridge/src/workspace"
)

const testResponseLimit = 1024

type publicationRecorder struct{ outcomes []string }

func (*publicationRecorder) EventAdmitted() {}

func (r *publicationRecorder) Publication(outcome string) { r.outcomes = append(r.outcomes, outcome) }

// newResponseServer returns a server that answers with size bytes. A chunked
// response carries no Content-Length, so the client cannot reject it up front.
func newResponseServer(t *testing.T, status, size int, chunked bool) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("X-Echo", "ok")
		if chunked {
			w.WriteHeader(status)
			_ = http.NewResponseController(w).Flush()
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(size))
			w.WriteHeader(status)
		}
		_, _ = w.Write(bytes.Repeat([]byte("x"), size))
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

func newLimitedRunnerMessage(t *testing.T, opts map[string]any) *message.RunnerMessage {
	t.Helper()
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("original"), nil))
	if opts["filePath"] == nil {
		return msg
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.WriteFile("artifact.bin", []byte("file")); err != nil {
		t.Fatal(err)
	}
	msg.SetWorkspace(w)
	return msg
}

func TestHTTPRunnerMaxResponseSize(t *testing.T) {
	for _, size := range []struct {
		name    string
		bytes   int
		wantErr bool
	}{
		{name: "below limit", bytes: testResponseLimit - 1},
		{name: "at limit", bytes: testResponseLimit},
		{name: "above limit", bytes: testResponseLimit + 1, wantErr: true},
	} {
		for _, transfer := range []struct {
			name    string
			chunked bool
		}{{name: "content length"}, {name: "chunked", chunked: true}} {
			for _, mode := range []struct {
				name     string
				filePath string
			}{{name: "payload"}, {name: "file", filePath: "artifact.bin"}} {
				t.Run(size.name+"/"+transfer.name+"/"+mode.name, func(t *testing.T) {
					server, requests := newResponseServer(t, http.StatusOK, size.bytes, transfer.chunked)
					opts := map[string]any{"method": "PUT", "url": server.URL, "timeout": "2s", "maxResponseBytes": testResponseLimit}
					if mode.filePath != "" {
						opts["filePath"] = mode.filePath
					}
					runner, err := NewRunner(mustParseRunnerConfig(t, opts))
					if err != nil {
						t.Fatal(err)
					}
					msg := newLimitedRunnerMessage(t, opts)
					err = runner.Process(context.Background(), message.NewRunnerInput(msg))
					if size.wantErr {
						if err == nil || !strings.Contains(err.Error(), "maxResponseBytes") || !strings.Contains(err.Error(), "1024 bytes") {
							t.Fatalf("Process() error = %v, want an error naming maxResponseBytes and the limit", err)
						}
					} else if err != nil {
						t.Fatalf("Process() error = %v", err)
					}

					metadata, data, err := msg.GetMetadataAndData()
					if err != nil {
						t.Fatal(err)
					}
					if size.wantErr || mode.filePath != "" {
						if string(data) != "original" {
							t.Errorf("payload has %d bytes, want the original payload", len(data))
						}
					} else if len(data) != size.bytes {
						t.Errorf("payload has %d bytes, want %d", len(data), size.bytes)
					}
					// File publications expose the response status on failure too.
					wantStatus := ""
					if !size.wantErr || mode.filePath != "" {
						wantStatus = "200"
					}
					if got := metadata["http.status"]; got != wantStatus {
						t.Errorf("http.status = %q, want %q", got, wantStatus)
					}
					if got := requests.Load(); got != 1 {
						t.Errorf("server received %d requests, want 1", got)
					}
				})
			}
		}
	}
}

func TestHTTPRunnerDefaultMaxResponseSize(t *testing.T) {
	const defaultLimit = 10 << 20
	server, _ := newResponseServer(t, http.StatusOK, defaultLimit+1, false)
	opts := map[string]any{"url": server.URL}
	runner, err := NewRunner(mustParseRunnerConfig(t, opts))
	if err != nil {
		t.Fatal(err)
	}
	msg := newLimitedRunnerMessage(t, opts)
	err = runner.Process(context.Background(), message.NewRunnerInput(msg))
	if err == nil || !strings.Contains(err.Error(), "maxResponseBytes") {
		t.Fatalf("Process() error = %v, want the default limit to apply", err)
	}
}

func TestHTTPRunnerRejectsNonPositiveMaxResponseSize(t *testing.T) {
	for _, limit := range []int{0, -1} {
		cfg := new(HTTPRunnerConfig)
		err := utils.ParseConfig(map[string]any{"url": "http://example.com", "maxResponseBytes": limit}, cfg)
		if err == nil || !strings.Contains(err.Error(), "MaxResponseBytes") {
			t.Errorf("ParseConfig(maxResponseBytes=%d) error = %v, want a validation error", limit, err)
		}
	}
}

func TestHTTPRunnerOversizedResponseKeepsPublicationOutcome(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		want   string
	}{
		{name: "accepted", status: http.StatusOK, want: "succeeded"},
		{name: "rejected", status: http.StatusBadGateway, want: "failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, _ := newResponseServer(t, test.status, testResponseLimit+1, true)
			opts := map[string]any{"url": server.URL, "maxResponseBytes": testResponseLimit}
			runner, err := NewRunner(mustParseRunnerConfig(t, opts))
			if err != nil {
				t.Fatal(err)
			}
			observer := &publicationRecorder{}
			ctx := telemetry.WithBoundaryObserver(context.Background(), observer)
			if err := runner.Process(ctx, message.NewRunnerInput(newLimitedRunnerMessage(t, opts))); err == nil {
				t.Fatal("Process() accepted an oversized response")
			}
			if len(observer.outcomes) != 1 || observer.outcomes[0] != test.want {
				t.Fatalf("publication outcomes = %v, want [%s]", observer.outcomes, test.want)
			}
		})
	}
}

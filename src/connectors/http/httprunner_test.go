package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/sandrolain/events-bridge/src/workspace"
)

const (
	httpRunnerErrCreate = "unexpected error creating runner: %v"
)

func mustParseRunnerConfig(t *testing.T, opts map[string]any) *HTTPRunnerConfig {
	t.Helper()
	cfg := new(HTTPRunnerConfig)
	if err := utils.ParseConfig(opts, cfg); err != nil {
		t.Fatalf("failed to parse runner config: %v", err)
	}
	return cfg
}

func TestHTTPRunnerForwardMetadata(t *testing.T) {
	for _, test := range []struct {
		name       string
		configured bool
		forward    []string
		fileMode   bool
		wantKeep   bool
		wantDrop   bool
	}{
		{name: "absent", wantKeep: true, wantDrop: true},
		{name: "empty", configured: true, forward: []string{}},
		{name: "selected keys", configured: true, forward: []string{"keep"}, wantKeep: true},
		{name: "case-sensitive keys", configured: true, forward: []string{"Keep"}},
		{name: "file mode", configured: true, forward: []string{"keep"}, fileMode: true, wantKeep: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			gotHeaders := make(chan http.Header, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotHeaders <- r.Header.Clone()
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()

			opts := map[string]any{"method": "POST", "url": server.URL, "timeout": "1s", "headers": map[string]string{"X-Configured": "configured"}}
			if test.configured {
				opts["forwardMetadata"] = test.forward
			}
			if test.fileMode {
				opts["filePath"] = "artifact.bin"
			}
			created, err := NewRunner(mustParseRunnerConfig(t, opts))
			if err != nil {
				t.Fatal(err)
			}
			msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), map[string]string{"keep": "yes", "drop": "no"}))
			if test.fileMode {
				w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.WriteFile("artifact.bin", []byte("file")); err != nil {
					t.Fatal(err)
				}
				msg.SetWorkspace(w)
			}
			if err := created.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
				t.Fatal(err)
			}
			headers := <-gotHeaders
			if got := headers.Get("keep"); (got != "") != test.wantKeep {
				t.Errorf("keep header = %q, want present=%t", got, test.wantKeep)
			}
			if got := headers.Get("drop"); (got != "") != test.wantDrop {
				t.Errorf("drop header = %q, want present=%t", got, test.wantDrop)
			}
			if got := headers.Get("X-Configured"); got != "configured" {
				t.Errorf("configured header = %q, want configured", got)
			}
		})
	}
}

func TestHTTPRunnerParseConfigPreservesEmptyForwardMetadata(t *testing.T) {
	cfg := mustParseRunnerConfig(t, map[string]any{"method": "POST", "url": "http://example.com", "forwardMetadata": []string{}})
	if cfg.ForwardMetadata == nil {
		t.Fatal("forwardMetadata decoded as nil; want a present empty list")
	}
	if len(cfg.ForwardMetadata) != 0 {
		t.Fatalf("forwardMetadata = %v, want empty", cfg.ForwardMetadata)
	}
}

func TestHTTPRunnerPublishesWorkspaceFileWithoutReplacingPayload(t *testing.T) {
	fileData := []byte{0, 0xff, 1, 2}
	gotBody := make(chan []byte, 1)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		gotBody <- body
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("response must not replace pipeline payload"))
	}))
	defer ts.Close()
	cfg := mustParseRunnerConfig(t, map[string]any{"method": "POST", "url": ts.URL, "timeout": "1s", "filePath": "artifact.bin"})
	created, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	runner := created.(*HTTPRunner)
	if !runner.RequiresWorkspace() {
		t.Fatal("file mode does not request workspace")
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.WriteFile("artifact.bin", fileData); err != nil {
		t.Fatal(err)
	}
	payload := []byte("unchanged payload")
	msg := message.NewRunnerMessage(testutil.NewAdapter(payload, nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	if body := <-gotBody; !bytes.Equal(body, fileData) {
		t.Fatalf("POST body = %v, want %v", body, fileData)
	}
	_, gotPayload, err := msg.GetMetadataAndData()
	if err != nil || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("payload after publish = %q, err=%v", gotPayload, err)
	}
	if got, err := w.ReadFile("artifact.bin"); err != nil || !bytes.Equal(got, fileData) {
		t.Fatalf("workspace file = %v, err=%v", got, err)
	}
}

func TestHTTPRunnerFileModePreservesFailureStatusAndWorkspace(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte("rejected"))
	}))
	defer ts.Close()
	runner, err := NewRunner(mustParseRunnerConfig(t, map[string]any{"method": "POST", "url": ts.URL, "filePath": "report.bin", "timeout": "1s"}))
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("report.bin", []byte{0, 0xff}); err != nil {
		t.Fatal(err)
	}
	payload := []byte("payload")
	msg := message.NewRunnerMessage(testutil.NewAdapter(payload, nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
		t.Fatal("Process() accepted a non-2xx response")
	}
	metadata, _ := msg.GetMetadata()
	if metadata["http.status"] != "422" {
		t.Fatalf("http.status = %q, want 422", metadata["http.status"])
	}
	_, got, err := msg.GetMetadataAndData()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload after failed publish = %q, err=%v", got, err)
	}
	if got, err := w.ReadFile("report.bin"); err != nil || !bytes.Equal(got, []byte{0, 0xff}) {
		t.Fatalf("file after failed publish = %v, err=%v", got, err)
	}
}

func TestHTTPRunnerFileModeHonorsWorkspaceReadLimit(t *testing.T) {
	runner, err := NewRunner(mustParseRunnerConfig(t, map[string]any{"method": "POST", "url": "http://127.0.0.1:1", "filePath": "large.bin", "timeout": "1s"}))
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxRead: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("large.bin", []byte("large")); err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil || !strings.Contains(err.Error(), "exceeds 2 bytes") {
		t.Fatalf("Process() error = %v, want workspace read limit error", err)
	}
}

func TestHTTPRunnerSuccess(t *testing.T) {
	// Create test server returning JSON with headers
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Always set echo headers (simplify deterministic test)
		w.Header().Set("X-Echo", "ok")
		w.Header().Set("X-Another", "value")
		w.WriteHeader(http.StatusCreated)
		if _, err := w.Write([]byte(`{"ok":true}`)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}))
	defer ts.Close()

	cfg := mustParseRunnerConfig(t, map[string]any{
		"method":  "POST",
		"url":     ts.URL,
		"timeout": "1s",
	})

	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(httpRunnerErrCreate, err)
	}
	runner, ok := r.(*HTTPRunner)
	if !ok {
		t.Fatalf("expected *HTTPRunner got %T", r)
	}

	stub := testutil.NewAdapter([]byte(`{"in":1}`), map[string]string{"X-Test-Meta": "meta-val"})
	msg := message.NewRunnerMessage(stub)

	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf("unexpected error processing: %v", err)
	}

	meta, data, err := msg.GetMetadataAndData()
	if err != nil {
		t.Fatalf("unexpected error getting message data: %v", err)
	}

	if string(data) != `{"ok":true}` {
		t.Fatalf("expected response body to overwrite payload, got %s", string(data))
	}

	if meta["http.status"] != fmt.Sprintf("%d", http.StatusCreated) {
		t.Fatalf("expected http.status %d got %s", http.StatusCreated, meta["http.status"])
	}
	if meta["x-echo"] != "ok" {
		t.Fatalf("expected x-echo header metadata, got %s", meta["x-echo"])
	}
	if meta["x-another"] != "value" {
		t.Fatalf("expected x-another header metadata, got %s", meta["x-another"])
	}
}

func TestHTTPRunnerReportsPublicationResponseBoundary(t *testing.T) {
	for _, test := range []struct {
		name       string
		statusCode int
		want       string
	}{
		{name: "success", statusCode: http.StatusCreated, want: "succeeded"},
		{name: "rejected", statusCode: http.StatusUnprocessableEntity, want: "failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.statusCode)
			}))
			defer server.Close()
			created, err := NewRunner(mustParseRunnerConfig(t, map[string]any{"method": "POST", "url": server.URL, "timeout": "1s"}))
			if err != nil {
				t.Fatal(err)
			}
			metrics, err := telemetry.NewLocalMetrics(time.Second, 10*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = metrics.Shutdown() }()
			ctx := telemetry.WithBoundaryObserver(context.Background(), metrics)
			msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), nil))
			processErr := created.Process(ctx, message.NewRunnerInput(msg))
			if test.statusCode < 300 && processErr != nil {
				t.Fatalf("Process() error = %v; want success", processErr)
			}
			if test.statusCode >= 300 && processErr == nil {
				t.Fatal("Process() error = nil; want non-2xx error")
			}
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) {
				for _, sample := range metrics.Snapshot().Samples {
					if sample.Publications[test.want] == 1 {
						return
					}
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatalf("publication outcome %q was not sampled", test.want)
		})
	}
}

func TestHTTPRunnerNon2XX(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer ts.Close()

	cfg := mustParseRunnerConfig(t, map[string]any{
		"method":  "GET",
		"url":     ts.URL,
		"timeout": "1s",
	})
	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(httpRunnerErrCreate, err)
	}
	runner, ok := r.(*HTTPRunner)
	if !ok {
		t.Fatal("failed to cast to HTTPRunner")
	}

	origPayload := []byte(`{"in":2}`)
	stub2 := testutil.NewAdapter(origPayload, map[string]string{"A": "b"})
	msg := message.NewRunnerMessage(stub2)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
		t.Fatalf("expected error for non-2xx response")
	}

	// Ensure payload unchanged
	_, data, err := msg.GetMetadataAndData()
	if err != nil {
		t.Fatalf("unexpected error getting message data: %v", err)
	}
	if string(data) != string(origPayload) {
		t.Fatalf("expected original payload unchanged, got %s", string(data))
	}
}

func TestHTTPRunnerTimeout(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	cfg := mustParseRunnerConfig(t, map[string]any{
		"method":  "GET",
		"url":     ts.URL,
		"timeout": "100ms",
	})
	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf(httpRunnerErrCreate, err)
	}
	runner, ok := r.(*HTTPRunner)
	if !ok {
		t.Fatal("failed to cast to HTTPRunner")
	}

	stub3 := testutil.NewAdapter([]byte("{}"), map[string]string{"A": "b"})
	msg := message.NewRunnerMessage(stub3)
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
		t.Fatalf("expected timeout error")
	}
}

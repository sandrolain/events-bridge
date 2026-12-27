package dashboard

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/telemetry"
)

func TestServerHealthAndEmbeddedDashboard(t *testing.T) {
	store := testStore(t, 1024)
	server := NewServer(store, nil)

	health, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/health", nil))
	if err != nil {
		t.Fatal(err)
	}
	if health.StatusCode != 200 {
		t.Fatalf("health status = %d", health.StatusCode)
	}
	_ = health.Body.Close()

	page, err := server.app.Test(httptest.NewRequest("GET", "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	if page.StatusCode != 200 {
		t.Fatalf("page status = %d", page.StatusCode)
	}
	if got := page.Header.Get("Content-Security-Policy"); got == "" {
		t.Fatal("dashboard page is missing Content-Security-Policy")
	}
	_ = page.Body.Close()

	assets, err := fs.ReadDir(webAssets, "web/assets")
	if err != nil {
		t.Fatal(err)
	}
	var script string
	for _, asset := range assets {
		if !asset.IsDir() && strings.HasSuffix(asset.Name(), ".js") {
			script = asset.Name()
			break
		}
	}
	if script == "" {
		t.Fatal("embedded dashboard has no JavaScript asset")
	}
	response, err := server.app.Test(httptest.NewRequest("GET", "/assets/"+script, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatalf("dashboard script status = %d; want 200", response.StatusCode)
	}
	if contentType := response.Header.Get("Content-Type"); !strings.Contains(contentType, "javascript") {
		t.Fatalf("dashboard script content type = %q; want JavaScript", contentType)
	}
}

func TestServerStaticHistoryRoutes(t *testing.T) {
	server := NewServer(testStore(t, 1024), nil)
	for _, path := range []string{"/runs", "/components"} {
		t.Run(path, func(t *testing.T) {
			response, err := server.app.Test(httptest.NewRequest("GET", path, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != 200 || !strings.Contains(response.Header.Get("Content-Type"), "text/html") {
				t.Fatalf("status/content-type = %d/%q", response.StatusCode, response.Header.Get("Content-Type"))
			}
		})
	}
}

func TestServerRejectsInvalidDashboardFilters(t *testing.T) {
	server := NewServer(testStore(t, 2048), nil)
	tests := []struct{ name, path string }{
		{"outcome_too_long", "/api/v1/runs?outcome=" + strings.Repeat("x", 33)},
		{"pipeline_too_long", "/api/v1/runs?pipeline=" + strings.Repeat("x", 129)},
		{"query_too_long", "/api/v1/runs?q=" + strings.Repeat("x", 201)},
		{"invalid_since", "/api/v1/runs?since=bad"},
		{"empty_since", "/api/v1/runs?since="},
		{"empty_until", "/api/v1/runs?until="},
		{"since_below_unixnano", "/api/v1/runs?since=1600-01-01T00:00:00Z"},
		{"until_above_unixnano", "/api/v1/runs?until=2500-01-01T00:00:00Z"},
		{"query_nul", "/api/v1/runs?q=a%00b"},
		{"reversed_range", "/api/v1/runs?since=2026-01-02T00:00:00Z&until=2026-01-01T00:00:00Z"},
		{"before_not_positive", "/api/v1/log-components/c/logs?before=0"},
		{"before_empty", "/api/v1/log-components/c/logs?before="},
		{"before_after_conflict", "/api/v1/log-components/c/logs?before=3&after=1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response, err := server.app.Test(httptest.NewRequest("GET", tt.path, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != 400 {
				t.Fatalf("status = %d, want 400", response.StatusCode)
			}
		})
	}
}

func TestServerPipelineFilterAndStatus(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	for _, run := range []Run{{ID: "a", Pipeline: "alpha", StartedAt: time.Now()}, {ID: "b", Pipeline: "beta", StartedAt: time.Now()}} {
		if err := store.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	for _, pipeline := range []string{"alpha", "beta"} {
		if _, err := store.AppendPipelineComponentLog(ctx, pipeline, "runner-0-copy", "runner", "", `{}`, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	metrics, err := telemetry.NewLocalMetrics(time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Shutdown()
	metrics.PipelineState("alpha", "restarting")
	metrics.PipelineRestart("alpha")
	server := NewServer(store, metrics)
	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/runs?pipeline=beta", nil))
	if err != nil {
		t.Fatal(err)
	}
	var page RunPage
	if err := json.NewDecoder(response.Body).Decode(&page); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if len(page.Runs) != 1 || page.Runs[0].ID != "b" || page.Runs[0].Pipeline != "beta" {
		t.Fatalf("pipeline filtered run page = %+v", page)
	}
	response, err = server.app.Test(httptest.NewRequest("GET", "/api/v1/log-components?pipeline=beta", nil))
	if err != nil {
		t.Fatal(err)
	}
	var components []LogComponent
	if err := json.NewDecoder(response.Body).Decode(&components); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if len(components) != 1 || components[0].Pipeline != "beta" || components[0].ID != "runner-0-copy" {
		t.Fatalf("pipeline filtered components = %+v", components)
	}
	response, err = server.app.Test(httptest.NewRequest("GET", "/api/v1/pipelines", nil))
	if err != nil {
		t.Fatal(err)
	}
	var pipelines []telemetry.PipelineSnapshot
	if err := json.NewDecoder(response.Body).Decode(&pipelines); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if len(pipelines) != 1 || pipelines[0].Pipeline != "alpha" || pipelines[0].State != "restarting" || pipelines[0].Restarts != 1 {
		t.Fatalf("pipeline status = %+v", pipelines)
	}
}

func TestServerRunFiltersAndBeforePagination(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	for _, run := range []Run{
		{ID: "match", StartedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), RepositoryURL: "https://example.test/repo", Outcome: "succeeded"},
		{ID: "skip", StartedAt: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), RepositoryURL: "https://other.test/repo", Outcome: "failed"},
	} {
		if err := store.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		_, _ = store.db.Exec(`UPDATE runs SET outcome=? WHERE id=?`, run.Outcome, run.ID)
	}
	for i := 0; i < 4; i++ {
		if _, err := store.AppendComponentLog(ctx, "c", "worker", "", `{}`, time.Unix(int64(i+1), 0)); err != nil {
			t.Fatal(err)
		}
	}
	server := NewServer(store, nil)
	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/runs?outcome=succeeded&q=EXAMPLE&since=2026-01-01T00:00:00Z&until=2026-01-02T00:00:00Z", nil))
	if err != nil {
		t.Fatal(err)
	}
	var page RunPage
	if err := json.NewDecoder(response.Body).Decode(&page); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if page.Total != 1 || len(page.Runs) != 1 || page.Runs[0].ID != "match" {
		t.Fatalf("filtered page = %#v", page)
	}
	for _, tt := range []struct {
		before int
		want   []int64
	}{{4, []int64{2, 3}}, {2, []int64{1}}, {1, []int64{}}} {
		response, err = server.app.Test(httptest.NewRequest("GET", fmt.Sprintf("/api/v1/log-components/c/logs?before=%d&limit=2", tt.before), nil))
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		var logs []LogEvent
		if err := json.Unmarshal(body, &logs); err != nil {
			t.Fatal(err)
		}
		if len(logs) != len(tt.want) {
			t.Fatalf("before=%d body=%s", tt.before, body)
		}
		if len(tt.want) == 0 && string(body) != "[]" {
			t.Fatalf("empty page JSON = %s, want []", body)
		}
		for i, sequence := range tt.want {
			if logs[i].Sequence != sequence {
				t.Fatalf("before=%d logs=%#v", tt.before, logs)
			}
		}
	}
}

func TestServerShutdownCancelsLogStreams(t *testing.T) {
	server := NewServer(nil, nil)
	cancelled := make(chan struct{})
	streamDone := make(chan struct{})
	go func() {
		streamSubscription(bufio.NewWriter(io.Discard), SubscribeResult{
			Events: make(chan LogEvent),
			Cancel: func() { close(cancelled) },
		}, server.streamCtx)
		close(streamDone)
	}()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("server shutdown failed: %v", err)
	}
	select {
	case <-streamDone:
	case <-time.After(time.Second):
		t.Fatal("log stream did not stop during server shutdown")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("log subscription was not cancelled during server shutdown")
	}
}

type errorWriter struct{}

func (errorWriter) Write([]byte) (int, error) { return 0, errors.New("client disconnected") }

func TestStreamWriteFailureCancelsSubscription(t *testing.T) {
	cancelled := make(chan struct{})
	done := make(chan struct{})
	go func() {
		streamSubscription(bufio.NewWriter(errorWriter{}), SubscribeResult{
			Replay: []LogEvent{{Sequence: 1, Stream: "stdout", Data: "line"}},
			Cancel: func() { close(cancelled) },
		}, context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("SSE stream did not stop after the client writer failed")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("SSE stream did not cancel its subscription after the write failed")
	}
}

func TestServerComponentLogsDecodesComponentID(t *testing.T) {
	store := testStore(t, 4096)
	ids := []string{"source-internal-0", "notify/source-internal-0"}
	for _, id := range ids {
		for i := 0; i < 2; i++ {
			if _, err := store.AppendComponentLog(context.Background(), id, "source", "", `{}`, time.Now()); err != nil {
				t.Fatal(err)
			}
		}
	}
	server := NewServer(store, nil)
	for _, id := range ids {
		for _, query := range []string{"", "?after=0", "?after=1", "?before=100"} {
			t.Run(id+query, func(t *testing.T) {
				path := "/api/v1/log-components/" + url.PathEscape(id) + "/logs" + query
				response, err := server.app.Test(httptest.NewRequest("GET", path, nil))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = response.Body.Close() }()
				var logs []LogEvent
				if err := json.NewDecoder(response.Body).Decode(&logs); err != nil {
					t.Fatal(err)
				}
				if len(logs) == 0 {
					t.Fatalf("GET %s returned no logs", path)
				}
			})
		}
	}
}

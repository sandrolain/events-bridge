package dashboard

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/telemetry"
)

func TestDashboardHostMiddlewareCoversEveryRoute(t *testing.T) {
	server := NewServer(nil, nil)
	prime, err := server.app.Test(httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
	if err != nil {
		t.Fatal(err)
	}
	prime.Body.Close()
	routes := server.app.GetRoutes()
	if len(routes) < 15 {
		t.Fatalf("found %d routes, want all routes of the dashboard", len(routes))
	}
	for _, route := range routes {
		path := route.Path
		for _, param := range route.Params {
			path = strings.ReplaceAll(path, ":"+param, "route-param")
		}
		path = strings.ReplaceAll(path, "*", "asset")
		if path == "" {
			path = "/"
		}
		req := httptest.NewRequest(route.Method, path, nil)
		req.Host = "foreign.example"
		response, err := server.app.Test(req)
		if err != nil {
			t.Fatalf("%s %s: %v", route.Method, path, err)
		}
		response.Body.Close()
		want := http.StatusForbidden
		if path == "/api/v1/health" {
			want = http.StatusOK
		}
		if response.StatusCode != want {
			t.Errorf("%s %s status = %d, want %d", route.Method, path, response.StatusCode, want)
		}
	}
}

func TestDashboardHostMiddlewareAllowsLocalAndConfiguredHosts(t *testing.T) {
	server := NewServer(nil, nil, "dashboard.example")
	for _, host := range []string{"localhost", "localhost:8081", "LOCALHOST", "LOCALHOST:8081", "127.0.0.1", "127.0.0.1:8081", "[::1]", "[::1]:8081", "[fe80::1%25en0]:8081", "DASHBOARD.EXAMPLE", "Dashboard.Example:8081"} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/metrics", nil)
		req.Host = host
		response, err := server.app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Errorf("host %q status = %d, want 200", host, response.StatusCode)
		}
	}
	for _, host := range []string{"dashboard.example.evil", "foreign.example", "a.example.", "127.0.0.1:0", "loca%E1%B8%BBhost", "da%C5%BFhboard.example"} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/metrics", nil)
		req.Host = host
		req.Header.Set("X-Forwarded-Host", "dashboard.example")
		response, err := server.app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusForbidden {
			t.Errorf("host %q status = %d, want 403", host, response.StatusCode)
		}
	}
	if allowedDashboardHost("", []string{"dashboard.example"}) {
		t.Error("missing host was accepted")
	}
}

func TestServerHealthAndEmbeddedDashboard(t *testing.T) {
	store := testStore(t, 1024)
	server := NewServer(store, nil, "example.com")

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
	server := NewServer(testStore(t, 1024), nil, "example.com")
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
	server := NewServer(testStore(t, 2048), nil, "example.com")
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
		{"component_pipeline_too_long", "/api/v1/log-components?pipeline=" + strings.Repeat("x", 129)},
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
	server := NewServer(store, metrics, "example.com")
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
	server := NewServer(store, nil, "example.com")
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
	server := NewServer(nil, nil, "example.com")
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

func TestStreamSubscriptionWritesGapBeforeReplayAndCloses(t *testing.T) {
	var output bytes.Buffer
	closed := make(chan LogEvent)
	close(closed)
	cancelled := false
	streamSubscription(bufio.NewWriter(&output), SubscribeResult{
		Gap:    true,
		Replay: []LogEvent{{Sequence: 4, Stream: "stderr", Data: "latest"}},
		Events: closed,
		Cancel: func() { cancelled = true },
	}, context.Background())
	got := output.String()
	gap := "event: gap\ndata: {}\n\n"
	event := "id: 4\nevent: log\ndata: {\"sequence\":4,\"at\":\"0001-01-01T00:00:00Z\",\"stream\":\"stderr\",\"data\":\"latest\"}\n\n"
	if !strings.HasPrefix(got, gap) || !strings.Contains(got, event) || strings.Index(got, gap) > strings.Index(got, event) {
		t.Fatalf("gap/replay stream order = %q", got)
	}
	if !cancelled {
		t.Fatal("closed event stream did not cancel its subscription")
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
	server := NewServer(store, nil, "example.com")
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

func TestServerRunAndLogErrorResponses(t *testing.T) {
	store := testStore(t, 4096)
	server := NewServer(store, nil, "example.com")
	for _, test := range []struct {
		name string
		path string
		want int
	}{
		{"invalid_limit", "/api/v1/runs?limit=many", 400},
		{"invalid_offset", "/api/v1/runs?offset=x", 400},
		{"negative_after", "/api/v1/log-components/c/logs?after=-1", 400},
		{"invalid_after", "/api/v1/log-components/c/logs?after=x", 400},
		{"invalid_limit", "/api/v1/log-components/c/logs?limit=0", 400},
		{"large_limit", "/api/v1/log-components/c/logs?limit=1001", 400},
		{"run_not_found", "/api/v1/runs/missing", 404},
		{"stream_not_found", "/api/v1/runs/missing/logs", 404},
		{"invalid_stream_cursor", "/api/v1/runs/missing/logs?after=x", 400},
	} {
		t.Run(test.name, func(t *testing.T) {
			response, err := server.app.Test(httptest.NewRequest("GET", test.path, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != test.want {
				t.Fatalf("GET %s status = %d, want %d", test.path, response.StatusCode, test.want)
			}
		})
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"/api/v1/runs",
		"/api/v1/runs/any",
		"/api/v1/runs/any/logs",
		"/api/v1/log-components",
		"/api/v1/log-components/c/logs",
	} {
		response, err := server.app.Test(httptest.NewRequest("GET", path, nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != 500 {
			t.Errorf("GET %s with closed store status = %d, want 500", path, response.StatusCode)
		}
	}
}

func TestServerNormalizesRunPagination(t *testing.T) {
	server := NewServer(testStore(t, 4096), nil, "example.com")
	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/runs?limit=-1&offset=-9", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var page RunPage
	if err := json.NewDecoder(response.Body).Decode(&page); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || page.Limit != 25 || page.Offset != 0 {
		t.Fatalf("negative pagination response = status %d, page %+v; want normalized defaults", response.StatusCode, page)
	}
}

func TestServerGetRunReturnsPersistedAttempts(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	if err := store.CreateRun(ctx, Run{ID: "details"}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveAttempt(ctx, "details", Attempt{RunnerIndex: 2, RunnerType: "copy", Number: 1, StartedAt: time.Unix(1, 0), FinishedAt: time.Unix(2, 0), Outcome: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(store, nil, "example.com")
	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/runs/details", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var run Run
	if err := json.NewDecoder(response.Body).Decode(&run); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || run.ID != "details" || len(run.Attempts) != 1 || run.Attempts[0].RunnerType != "copy" || run.Attempts[0].FinishedAt.IsZero() {
		t.Fatalf("GET run response = %+v, status %d", run, response.StatusCode)
	}
}

func TestServerGetRunHidesStoredDecodeFailure(t *testing.T) {
	store := testStore(t, 4096)
	if err := store.CreateRun(context.Background(), Run{ID: "corrupt"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE runs SET stages_json='not-json' WHERE id='corrupt'`); err != nil {
		t.Fatal(err)
	}
	server := NewServer(store, nil, "example.com")
	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/runs/corrupt", nil))
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if response.StatusCode != 500 || strings.Contains(string(body), "not-json") || strings.Contains(string(body), "decode dashboard run") {
		t.Fatalf("corrupt run response = %d %q; want generic 500", response.StatusCode, body)
	}
}

func TestServerSSEEndpointReturnsReplayAndClosesCanceledStream(t *testing.T) {
	store := testStore(t, 4096)
	if err := store.CreateRun(context.Background(), Run{ID: "stream-run"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendLog(context.Background(), "stream-run", "stdout", "ready\n", time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	server := NewServer(store, nil, "example.com")
	server.cancelStreams()
	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/runs/stream-run/logs?after=0", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || response.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("SSE response status/content type = %d/%q", response.StatusCode, response.Header.Get("Content-Type"))
	}
	if !strings.Contains(string(body), "id: 1\nevent: log\n") || !strings.Contains(string(body), `"data":"ready\n"`) {
		t.Fatalf("SSE response body = %q; want replayed log event", body)
	}
	store.subMu.Lock()
	defer store.subMu.Unlock()
	if len(store.subscribers["stream-run"]) != 0 {
		t.Fatal("canceled SSE response left a live store subscription")
	}
}

func TestServerMetricsFilterAndStaticFallbacks(t *testing.T) {
	metrics, err := telemetry.NewLocalMetrics(time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Shutdown()
	server := NewServer(testStore(t, 4096), metrics, "example.com")

	response, err := server.app.Test(httptest.NewRequest("GET", "/api/v1/metrics?pipeline=alpha", nil))
	if err != nil {
		t.Fatal(err)
	}
	var snapshot telemetry.MetricsSnapshot
	if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if len(snapshot.Samples) != 0 {
		t.Fatalf("empty metrics snapshot unexpectedly contains samples: %+v", snapshot.Samples)
	}

	response, err = server.app.Test(httptest.NewRequest("GET", "/api/v1/metrics?pipeline="+strings.Repeat("x", 129), nil))
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != 400 {
		t.Fatalf("oversized metrics filter status = %d, want 400", response.StatusCode)
	}

	for _, path := range []string{"/runs/abc/attempts", "/components/source/runner", "/dead-events"} {
		response, err := server.app.Test(httptest.NewRequest("GET", path, nil))
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			t.Fatal(readErr)
		}
		if response.StatusCode != 200 || !strings.Contains(string(body), "<!doctype html") {
			t.Errorf("GET %s = status %d, body starts %q; want embedded SPA", path, response.StatusCode, body[:min(len(body), 32)])
		}
	}
	response, err = server.app.Test(httptest.NewRequest("GET", "/assets/not-present.js", nil))
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != 404 {
		t.Fatalf("missing asset status = %d, want 404", response.StatusCode)
	}
}

func TestServerEmptyMetricsRoutesWithoutObserver(t *testing.T) {
	server := NewServer(testStore(t, 4096), nil, "example.com")
	for _, path := range []string{"/api/v1/metrics", "/api/v1/pipelines"} {
		response, err := server.app.Test(httptest.NewRequest("GET", path, nil))
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			t.Fatal(readErr)
		}
		if response.StatusCode != 200 {
			t.Errorf("GET %s status = %d, want 200", path, response.StatusCode)
		}
		if path == "/api/v1/pipelines" && string(body) != "[]" {
			t.Errorf("pipelines without metrics = %s, want []", body)
		}
	}
}

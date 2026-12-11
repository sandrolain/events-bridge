package dashboard

import (
	"bufio"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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

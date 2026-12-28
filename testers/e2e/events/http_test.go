//go:build e2e

package eventse2e

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/stretchr/testify/require"
)

type capturedRequest struct {
	body   []byte
	method string
	trace  string
}

func captureRequest(r *http.Request) (capturedRequest, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 4097))
	return capturedRequest{body: body, method: r.Method, trace: r.Header.Get("X-E2E-Trace")}, err
}

func takeRequest(t *testing.T, requests <-chan capturedRequest) capturedRequest {
	t.Helper()
	select {
	case req := <-requests:
		require.Equal(t, http.MethodPost, req.method)
		return req
	case <-time.After(eventTimeout):
		t.Fatal("destination did not receive a request")
		return capturedRequest{}
	}
}

func requireNoRequest(t *testing.T, requests <-chan capturedRequest) {
	t.Helper()
	select {
	case req := <-requests:
		t.Fatalf("unexpected publication to destination: %x", req.body)
	default:
	}
}

func testHTTPPipeline(t *testing.T, binary string) {
	requests := make(chan capturedRequest, 8)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, err := captureRequest(r)
		if err != nil {
			http.Error(w, "read fixture request", http.StatusBadRequest)
			return
		}
		select {
		case requests <- req:
		default:
			http.Error(w, "fixture capture queue full", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-E2E-Receipt", "stored")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "stored")
	}))
	t.Cleanup(receiver.Close)

	address := httpAddress(t)
	jsonRunner := transform(`{"value": $uppercase(value), "trace": $lookup($metadata, "x-e2e-trace")}`)
	jsonRunner.IfExpr = `metadata["x-e2e-route"] != "binary"`
	jsonRunner.FilterExpr = `metadata["x-e2e-route"] != "drop"`
	startBridge(t, binary, config.Config{
		Source: connectors.SourceConfig{Type: "http", Reply: true, Options: map[string]any{
			"address": address, "method": "POST", "path": "/events",
		}},
		Runners: []connectors.RunnerConfig{jsonRunner, publishHTTP(receiver.URL)},
	})
	waitHTTPSource(t, address)
	endpoint := "http://" + address + "/events"

	t.Run("transform-and-reply", func(t *testing.T) {
		// The destination status and headers stay out of the reply: only its body becomes the payload.
		status, headers, body := sendHTTPEvent(t, endpoint, "json", []byte(`{"value":"input"}`))
		require.Equal(t, http.StatusOK, status)
		require.Empty(t, headers.Get("X-E2E-Receipt"))
		require.Equal(t, "stored", string(body))
		req := takeRequest(t, requests)
		require.JSONEq(t, `{"value":"INPUT","trace":"fixture-42"}`, string(req.body))
		require.Equal(t, "fixture-42", req.trace)
		requireNoRequest(t, requests)
	})

	t.Run("filtered-event", func(t *testing.T) {
		status, _, _ := sendHTTPEvent(t, endpoint, "drop", []byte(`{"value":"filtered"}`))
		require.Equal(t, http.StatusAccepted, status)
		requireNoRequest(t, requests)
	})

	t.Run("invalid-json", func(t *testing.T) {
		status, _, _ := sendHTTPEvent(t, endpoint, "json", []byte(`{"value":`))
		require.Equal(t, http.StatusInternalServerError, status)
		requireNoRequest(t, requests)
	})

	t.Run("opaque-binary", func(t *testing.T) {
		payload := []byte{0x00, 0xff, 0x7f, 0x0a}
		status, _, _ := sendHTTPEvent(t, endpoint, "binary", payload)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, payload, takeRequest(t, requests).body)
		requireNoRequest(t, requests)
	})
}

func sendHTTPEvent(t *testing.T, endpoint, route string, payload []byte) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, bytes.NewReader(payload))
	require.NoError(t, err)
	contentType := "application/json"
	if route == "binary" {
		contentType = "application/octet-stream"
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-E2E-Route", route)
	req.Header.Set("X-E2E-Trace", "fixture-42")
	client := &http.Client{Timeout: eventTimeout}
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	return res.StatusCode, res.Header, body
}

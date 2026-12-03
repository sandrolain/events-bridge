package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReceiverCapturesBinaryRequestsByScenarioAndSequence(t *testing.T) {
	store := new(captureStore)
	server := httptest.NewServer(newHandler(store, 8))
	defer server.Close()

	for _, item := range []struct {
		scenario string
		body     []byte
	}{{"first", []byte{0, 0xff, 0x80}}, {"second", []byte("second")}} {
		req, err := http.NewRequest(http.MethodPost, server.URL+"/capture", bytes.NewReader(item.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-E2E-Scenario", item.scenario)
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusAccepted {
			t.Fatalf("capture status = %d; want %d", response.StatusCode, http.StatusAccepted)
		}
	}

	response, err := http.Get(server.URL + "/captures?scenario=first")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var got []capture
	if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Sequence != 1 || got[0].Scenario != "first" || !bytes.Equal(got[0].Body, []byte{0, 0xff, 0x80}) {
		t.Fatalf("scenario capture = %+v; want first binary request", got)
	}
}

func TestReceiverRejectsMissingScenarioAndOversizedBody(t *testing.T) {
	store := new(captureStore)
	server := httptest.NewServer(newHandler(store, 3))
	defer server.Close()

	response, err := http.Post(server.URL+"/capture", "application/octet-stream", bytes.NewReader([]byte("x")))
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing scenario status = %d; want %d", response.StatusCode, http.StatusBadRequest)
	}

	req, err := http.NewRequest(http.MethodPost, server.URL+"/capture", bytes.NewReader([]byte("four")))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-E2E-Scenario", "large")
	response, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d; want %d", response.StatusCode, http.StatusRequestEntityTooLarge)
	}
	if got := len(store.list("")); got != 0 {
		t.Fatalf("unexpected capture count = %d", got)
	}
}

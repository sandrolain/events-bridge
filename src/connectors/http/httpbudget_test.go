package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

func TestHTTPSourceReturnsGatewayTimeoutWhenQueueStaysFull(t *testing.T) {
	source := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "timeout": "200ms", "maxConcurrentRequests": 2})
	if _, err := source.Produce(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	req, err := http.NewRequest(http.MethodPost, "http://"+source.listener.Addr().String()+"/test", strings.NewReader("event"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Request-ID", "queued-1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusGatewayTimeout || response.Header.Get("X-Request-ID") != "queued-1" {
		t.Fatalf("response = %d, request ID %q", response.StatusCode, response.Header.Get("X-Request-ID"))
	}
}

func TestHTTPSourceConcurrentRequestsKeepTheirOwnResponse(t *testing.T) {
	const requests = 40
	source := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "timeout": "5s", "maxConcurrentRequests": requests, "rateLimit": map[string]any{"enabled": false}})
	stream, err := source.Produce(t.Context(), requests)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	go func() {
		for range requests {
			select {
			case msg, ok := <-stream:
				if !ok {
					return
				}
				go func(msg *message.RunnerMessage) {
					body, _ := msg.GetData()
					_ = msg.GetOriginal().Ack(&message.Reply{Response: &message.Response{
						StatusCode: http.StatusOK,
						Headers:    map[string][]string{"Content-Type": {"application/xml"}},
						Body:       []byte("<item>" + string(body) + "</item>"),
					}})
				}(msg)
			case <-time.After(5 * time.Second):
				return
			}
		}
	}()

	url := "http://" + source.listener.Addr().String() + "/test"
	var group sync.WaitGroup
	for i := range requests {
		group.Go(func() {
			sent := fmt.Sprint(i)
			response, err := http.Post(url, "text/plain", strings.NewReader(sent)) //nolint:gosec // local test server
			if err != nil {
				t.Error(err)
				return
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil || response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/xml" || string(body) != "<item>"+sent+"</item>" {
				t.Errorf("request %s: status %d, type %q, body %q, err %v", sent, response.StatusCode, response.Header.Get("Content-Type"), body, err)
			}
		})
	}
	group.Wait()
}

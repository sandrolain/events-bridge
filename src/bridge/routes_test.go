package bridge

import (
	"context"
	"testing"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

type routeHTTPSource struct {
	*testutil.Adapter
	request *message.HTTPRequest
}

func (s *routeHTTPSource) GetHTTPRequest() *message.HTTPRequest { return s.request }

type routeCaptureRunner struct {
	calls    int
	metadata map[string]string
}

func (r *routeCaptureRunner) Process(_ context.Context, input *message.RunnerInput) error {
	r.calls++
	r.metadata, _ = input.GetMetadata()
	return nil
}

func (*routeCaptureRunner) Close() error { return nil }

func TestRouteMatcherUsesServeMuxPrecedenceAndMetadata(t *testing.T) {
	matcher, _, err := newRouteMatcher([]connectors.RunnerConfig{
		{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{
			"http.method": "GET", "http.path": "/items/{itemID}", "http.query.tag": "alpha, beta",
		}}},
		{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{
			"http.method": "GET", "http.path": "/items/new", "http.query.tag": "alpha, beta",
		}}},
		{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{
			"http.method": "GET", "http.path": "/assets/{rest...}", "http.header.x-mode": "a, b",
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}

	static := message.NewRunnerMessage(&routeHTTPSource{
		Adapter: testutil.NewAdapter(nil, nil),
		request: &message.HTTPRequest{Method: "GET", Path: "/items/new", Query: map[string][]string{"tag": {"alpha", "beta"}}},
	})
	if index, _, err := matcher.Match(static); err != nil || index != 1 {
		t.Fatalf("static route index = %d, want 1", index)
	}

	variable := message.NewRunnerMessage(&routeHTTPSource{
		Adapter: testutil.NewAdapter(nil, nil),
		request: &message.HTTPRequest{Method: "GET", Path: "/items/42", Query: map[string][]string{"tag": {"alpha", "beta"}}},
	})
	if index, params, err := matcher.Match(variable); err != nil || index != 0 || params["itemID"] != "42" {
		t.Fatalf("variable route = (%d, %v), want (0, itemID=42)", index, params)
	}

	catchAll := message.NewRunnerMessage(&routeHTTPSource{
		Adapter: testutil.NewAdapter(nil, nil),
		request: &message.HTTPRequest{Method: "GET", Path: "/assets/css/site.css", Headers: map[string][]string{"x-mode": {"a", "b"}}},
	})
	if index, params, err := matcher.Match(catchAll); err != nil || index != 2 || params["rest"] != "css/site.css" {
		t.Fatalf("catch-all route = (%d, %v), want (2, rest=css/site.css)", index, params)
	}

	miss := message.NewRunnerMessage(&routeHTTPSource{
		Adapter: testutil.NewAdapter(nil, nil),
		request: &message.HTTPRequest{Method: "GET", Path: "/items/42", Query: map[string][]string{"tag": {"alpha", "wrong"}}},
	})
	if index, _, err := matcher.Match(miss); err != nil || index != -1 {
		t.Fatalf("query mismatch selected route %d", index)
	}
}

func TestRouteMatcherRejectsInvalidAndOverlappingPatterns(t *testing.T) {
	tests := []struct {
		name    string
		runners []connectors.RunnerConfig
	}{
		{
			name: "conflicting path patterns",
			runners: []connectors.RunnerConfig{
				{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "/items/{id}"}}},
				{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "/items/{name}"}}},
			},
		},
		{
			name: "overlapping same pattern",
			runners: []connectors.RunnerConfig{
				{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "/items/{id}", "event.type": "book"}}},
				{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "/items/{id}"}}},
			},
		},
		{
			name: "invalid pattern",
			runners: []connectors.RunnerConfig{
				{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{"http.path": "/items/{id...}/edit"}}},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, _, err := newRouteMatcher(test.runners); err == nil {
				t.Fatal("expected route configuration error")
			}
		})
	}
}

func TestRouteMatcherSupportsSourceAgnosticMetadata(t *testing.T) {
	matcher, first, err := newRouteMatcher([]connectors.RunnerConfig{
		{Type: "nats", Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{
			"source.type": "nats", "event.type": "book.created", "nats.subject": "books.created",
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if first != 0 {
		t.Fatalf("first route index = %d, want 0", first)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{
		"source.type": "nats", "event.type": "book.created", "nats.subject": "books.created",
	}))
	if index, params, err := matcher.Match(msg); err != nil || index != 0 || len(params) != 0 {
		t.Fatalf("metadata route = (%d, %v, %v), want (0, empty, nil)", index, params, err)
	}
}

func TestRoutedRunnerIsTerminalAndRouteMissKeepsOrdinaryChain(t *testing.T) {
	routes := []connectors.RunnerConfig{
		{Type: "before"},
		{Type: "function", Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{"source.type": "nats", "http.method": "POST", "http.path": "/books/{id}"}}},
		{Type: "after"},
	}
	matcher, firstRoute, err := newRouteMatcher(routes)
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name      string
		request   *message.HTTPRequest
		wantCalls [3]int
		wantParam string
	}{
		{name: "matched route", request: &message.HTTPRequest{Method: "POST", Path: "/books/7"}, wantCalls: [3]int{1, 1, 0}, wantParam: "7"},
		{name: "route miss", request: &message.HTTPRequest{Method: "GET", Path: "/books/7"}, wantCalls: [3]int{1, 0, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			runners := []*routeCaptureRunner{{}, {}, {}}
			bridge := &EventsBridge{cfg: &config.Config{Source: connectors.SourceConfig{Type: "nats"}}, logger: newTestLogger(), routeMatcher: matcher, firstRouteIndex: firstRoute}
			msg := message.NewRunnerMessage(&routeHTTPSource{
				Adapter: testutil.NewAdapter(nil, map[string]string{"source.type": "spoofed"}),
				request: test.request,
			})
			for i := range routes {
				got, keep, processErr := bridge.processRunnerMessage(context.Background(), msg, i, runners[i], routes[i], nil, nil)
				if processErr != nil || !keep || got != msg {
					t.Fatalf("runner %d result = (%p, %v, %v)", i, got, keep, processErr)
				}
			}
			for i, runner := range runners {
				if runner.calls != test.wantCalls[i] {
					t.Errorf("runner %d calls = %d, want %d", i, runner.calls, test.wantCalls[i])
				}
			}
			if test.wantParam != "" && runners[1].metadata["route.params.id"] != test.wantParam {
				t.Errorf("captured route parameter = %q, want %q", runners[1].metadata["route.params.id"], test.wantParam)
			}
		})
	}
}

func TestRouteMatcherRejectsEmptyRouteMetadata(t *testing.T) {
	_, _, err := newRouteMatcher([]connectors.RunnerConfig{{Route: &connectors.RunnerRouteConfig{}}})
	if err == nil {
		t.Fatalf("empty route metadata error = %v", err)
	}
}

func TestRouteMatcherIgnoresHTTPKeysFromNonHTTPSources(t *testing.T) {
	matcher, _, err := newRouteMatcher([]connectors.RunnerConfig{
		{Route: &connectors.RunnerRouteConfig{Metadata: map[string]string{
			"http.method": "GET", "http.path": "/admin",
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	spoofed := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{
		"http.method": "GET", "http.path": "/admin",
	}))
	if index, _, err := matcher.Match(spoofed); err != nil || index != -1 {
		t.Fatalf("non-HTTP message with http.* metadata matched route %d (err %v), want no match", index, err)
	}
	fromHTTP := message.NewRunnerMessage(&routeHTTPSource{
		Adapter: testutil.NewAdapter(nil, nil),
		request: &message.HTTPRequest{Method: "GET", Path: "/admin"},
	})
	if index, _, err := matcher.Match(fromHTTP); err != nil || index != 0 {
		t.Fatalf("HTTP request route = (%d, %v), want index 0", index, err)
	}
}

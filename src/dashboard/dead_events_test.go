package dashboard

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/sandrolain/events-bridge/src/broker"
)

type fakeDeadEventStore struct {
	queues             []DeadQueue
	events             []DeadEventInfo
	listErr, mutateErr error
	action             string
}

func (f *fakeDeadEventStore) DeadQueues() []DeadQueue { return f.queues }
func (f *fakeDeadEventStore) DeadEvents(_, _ string, _, _ int) ([]DeadEventInfo, error) {
	return f.events, f.listErr
}
func (f *fakeDeadEventStore) RequeueDead(_, _, _ string) error {
	f.action = "requeue"
	return f.mutateErr
}
func (f *fakeDeadEventStore) DeleteDead(_, _, _ string) error {
	f.action = "delete"
	return f.mutateErr
}

func deadEventsApp(store DeadEventStore, enabled bool) *fiber.App {
	server := NewServer(nil, nil)
	server.SetDeadEventStore(store, enabled)
	return server.app
}

type deadHTTPResponse struct {
	Code int
	Body string
}

func deadRequest(t *testing.T, app *fiber.App, method, target, body string, headers map[string]string) deadHTTPResponse {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Host = "localhost:8081"
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	response, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return deadHTTPResponse{Code: response.StatusCode, Body: string(data)}
}

func TestDeadEventRoutesPayloadFreeAndEmptyWithoutBroker(t *testing.T) {
	response := deadRequest(t, deadEventsApp(nil, false), "GET", "/api/v1/dead-queues", "", nil)
	if response.Code != 200 || response.Body != "{\"managementEnabled\":false,\"queues\":[]}" {
		t.Fatalf("queues response = %d %s", response.Code, response.Body)
	}
	store := &fakeDeadEventStore{events: []DeadEventInfo{{ID: "id", Pipeline: "pipe", Topic: "topic", Attempts: 2, Created: time.Unix(1, 0).UTC(), Size: 24, Metadata: map[string]string{"kind": "test"}}}}
	response = deadRequest(t, deadEventsApp(store, false), "GET", "/api/v1/dead-events?pipeline=pipe&topic=topic", "", nil)
	if response.Code != 200 || strings.Contains(response.Body, "payload") || !strings.Contains(response.Body, `"size":24`) {
		t.Fatalf("events response = %d %s", response.Code, response.Body)
	}
}

func TestDeadEventRouteHostAndQueryValidation(t *testing.T) {
	app := deadEventsApp(&fakeDeadEventStore{}, false)
	for _, host := range []string{"dashboard.example", "localhost.example"} {
		req := httptest.NewRequest("GET", "/api/v1/dead-queues", nil)
		req.Host = host
		response, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != 403 {
			t.Errorf("host %q status = %d, want 403", host, response.StatusCode)
		}
		response.Body.Close()
	}
	for _, target := range []string{"/api/v1/dead-events", "/api/v1/dead-events?pipeline=p&topic=t&limit=501", "/api/v1/dead-events?pipeline=p&topic=t&offset=-1"} {
		if response := deadRequest(t, app, "GET", target, "", nil); response.Code != 400 {
			t.Errorf("%s status = %d, want 400", target, response.Code)
		}
	}
}

func TestDeadEventFiltersAndOriginsRejectMalformedValues(t *testing.T) {
	app := deadEventsApp(&fakeDeadEventStore{}, false)
	for _, target := range []string{
		"/api/v1/dead-events?pipeline=" + strings.Repeat("p", 129) + "&topic=t",
		"/api/v1/dead-events?pipeline=p&topic=" + strings.Repeat("t", 129),
		"/api/v1/dead-events?pipeline=p&topic=t&limit=nope",
		"/api/v1/dead-events?pipeline=p&topic=t&offset=nope",
	} {
		if response := deadRequest(t, app, "GET", target, "", nil); response.Code != 400 {
			t.Errorf("%s status = %d, want 400", target, response.Code)
		}
	}
	for _, origin := range []string{"not a URL", "//localhost:8081", "http://user@localhost:8081"} {
		if sameRequestHost(origin, "localhost:8081") {
			t.Errorf("malformed or credentialed origin %q was accepted", origin)
		}
	}
}

func TestDeadEventListErrorsAreMappedWithoutDetails(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want int
	}{{name: "unknown subscription", err: broker.ErrUnknownSubscription, want: 404}, {name: "internal", err: errors.New("private details"), want: 500}} {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeDeadEventStore{listErr: test.err}
			response := deadRequest(t, deadEventsApp(store, false), "GET", "/api/v1/dead-events?pipeline=p&topic=t", "", nil)
			if response.Code != test.want {
				t.Fatalf("status = %d, want %d", response.Code, test.want)
			}
			if strings.Contains(response.Body, "private details") {
				t.Fatalf("internal detail leaked: %s", response.Body)
			}
		})
	}
}

func TestDeadEventMutationProtectionsAndErrors(t *testing.T) {
	validHeaders := map[string]string{"Content-Type": "application/json"}
	body := `{"pipeline":"p","topic":"t","id":"i"}`
	tests := []struct {
		name, host string
		enabled    bool
		headers    map[string]string
		body       string
		err        error
		want       int
	}{
		{name: "disabled", host: "localhost:8081", headers: validHeaders, body: body, want: 403},
		{name: "bad host", host: "evil.example", enabled: true, headers: validHeaders, body: body, want: 403},
		{name: "wrong origin", host: "localhost:8081", enabled: true, headers: map[string]string{"Content-Type": "application/json", "Origin": "http://evil.example"}, body: body, want: 403},
		{name: "fetch site", host: "localhost:8081", enabled: true, headers: map[string]string{"Content-Type": "application/json", "Sec-Fetch-Site": "cross-site"}, body: body, want: 403},
		{name: "content type", host: "localhost:8081", enabled: true, headers: map[string]string{"Content-Type": "text/plain"}, body: body, want: 415},
		{name: "bad json", host: "localhost:8081", enabled: true, headers: validHeaders, body: "{", want: 400},
		{name: "missing fields", host: "localhost:8081", enabled: true, headers: validHeaders, body: `{"pipeline":"p"}`, want: 400},
		{name: "unknown", host: "localhost:8081", enabled: true, headers: validHeaders, body: body, err: broker.ErrDeadEventNotFound, want: 404},
		{name: "unknown queue", host: "localhost:8081", enabled: true, headers: validHeaders, body: body, err: broker.ErrUnknownSubscription, want: 404},
		{name: "full", host: "localhost:8081", enabled: true, headers: validHeaders, body: body, err: broker.ErrQueueFull, want: 409},
		{name: "internal error", host: "localhost:8081", enabled: true, headers: validHeaders, body: body, err: errors.New("private details"), want: 500},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeDeadEventStore{mutateErr: test.err}
			app := deadEventsApp(store, test.enabled)
			req := httptest.NewRequest("POST", "/api/v1/dead-events/requeue", strings.NewReader(test.body))
			req.Host = test.host
			for key, value := range test.headers {
				req.Header.Set(key, value)
			}
			response, err := app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			data, readErr := io.ReadAll(response.Body)
			response.Body.Close()
			if readErr != nil {
				t.Fatal(readErr)
			}
			if response.StatusCode != test.want {
				t.Fatalf("status = %d, want %d; body=%s", response.StatusCode, test.want, data)
			}
			if test.want == 500 && strings.Contains(string(data), "private details") {
				t.Fatalf("internal detail leaked: %s", data)
			}
		})
	}
}

func TestDeadEventMutationActionsReturnNoContent(t *testing.T) {
	for _, route := range []struct{ path, want string }{{"requeue", "requeue"}, {"delete", "delete"}} {
		store := &fakeDeadEventStore{}
		response := deadRequest(t, deadEventsApp(store, true), "POST", "/api/v1/dead-events/"+route.path, `{"pipeline":"p","topic":"t","id":"i"}`, map[string]string{"Content-Type": "application/json", "Origin": "http://localhost:8081", "Sec-Fetch-Site": "same-origin"})
		if response.Code != 204 || store.action != route.want {
			t.Errorf("%s response=%d action=%q", route.path, response.Code, store.action)
		}
	}
}

func TestDeadEventMutationAllowsConfiguredHostOnlyWithMatchingOrigin(t *testing.T) {
	for _, test := range []struct {
		name   string
		origin string
		want   int
	}{
		{name: "matching origin", origin: "https://dashboard.example:8443", want: http.StatusNoContent},
		{name: "foreign origin", origin: "https://foreign.example:8443", want: http.StatusForbidden},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeDeadEventStore{}
			server := NewServer(nil, nil, "dashboard.example")
			server.SetDeadEventStore(store, true)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/dead-events/requeue", strings.NewReader(`{"pipeline":"p","topic":"t","id":"i"}`))
			req.Host = "dashboard.example:8443"
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Origin", test.origin)
			req.Header.Set("Sec-Fetch-Site", "same-origin")
			response, err := server.app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != test.want {
				t.Fatalf("status = %d, want %d", response.StatusCode, test.want)
			}
		})
	}
}

func TestDeadEventMutationReturnsNotFoundWithoutConfiguredStore(t *testing.T) {
	response := deadRequest(t, deadEventsApp(nil, true), "POST", "/api/v1/dead-events/requeue", `{"pipeline":"p","topic":"t","id":"i"}`, map[string]string{"Content-Type": "application/json"})
	if response.Code != 404 {
		t.Fatalf("mutation without configured store = %d, want 404", response.Code)
	}
}

func TestDeadEventsViewIsServedOnDirectLoad(t *testing.T) {
	server := NewServer(nil, nil, "example.com")
	response, err := server.app.Test(httptest.NewRequest(http.MethodGet, "/dead-events", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
}

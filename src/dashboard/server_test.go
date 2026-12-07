package dashboard

import (
	"net/http/httptest"
	"testing"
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
}

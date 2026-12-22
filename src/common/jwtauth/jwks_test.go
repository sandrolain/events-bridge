package jwtauth

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
)

// countingJWKS serves a configurable key set and counts fetches.
type countingJWKS struct {
	server  *httptest.Server
	fetches atomic.Int64
	mu      sync.Mutex
	keys    []map[string]string
	delay   time.Duration
}

func newCountingJWKS(t *testing.T, kids ...string) *countingJWKS {
	t.Helper()
	s := &countingJWKS{}
	s.setKeys(t, kids...)
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.fetches.Add(1)
		s.mu.Lock()
		keys, delay := s.keys, s.delay
		s.mu.Unlock()
		time.Sleep(delay)
		if err := json.NewEncoder(w).Encode(map[string]any{"keys": keys}); err != nil {
			t.Logf("failed to encode JWKS: %v", err)
		}
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *countingJWKS) setKeys(t *testing.T, kids ...string) {
	t.Helper()
	mock := SetupMockJWKSServer(t)
	defer mock.Close()
	keys := make([]map[string]string, 0, len(kids))
	for _, kid := range kids {
		keys = append(keys, map[string]string{
			"kid": kid,
			"kty": "RSA",
			"n":   encodeRSAModulus(mock.publicKey.N),
			"e":   encodeRSAExponent(mock.publicKey.E),
		})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = keys
}

func newTestValidator(t *testing.T, url string) *Validator {
	t.Helper()
	v, err := NewValidator(&Config{
		Enabled:             true,
		JWKsURL:             url,
		JWKsRefreshInterval: time.Hour,
		AllowedAlgorithms:   []string{"RS256"},
	}, slog.Default())
	if err != nil {
		t.Fatalf(errUnexpectedErr, err)
	}
	t.Cleanup(func() { _ = v.Close() })
	return v
}

func lookupKey(v *Validator, kid string) error {
	token := jwtgo.New(jwtgo.SigningMethodRS256)
	token.Header["kid"] = kid
	_, err := v.keyFunc(token)
	return err
}

func TestValidatorUnknownKidRefreshIsRateLimited(t *testing.T) {
	s := newCountingJWKS(t, "key-1")
	v := newTestValidator(t, s.server.URL)

	for range 20 {
		if err := lookupKey(v, "unknown"); err == nil {
			t.Fatal(errExpectedErr)
		}
	}

	// One initial fetch and one on-demand refresh.
	if got := s.fetches.Load(); got != 2 {
		t.Fatalf("fetches = %d, want 2", got)
	}
}

func TestValidatorConcurrentUnknownKidSharesRefresh(t *testing.T) {
	s := newCountingJWKS(t, "key-1")
	v := newTestValidator(t, s.server.URL)
	// Without an interval, only the in-flight collapsing can limit fetches.
	v.jwksClient.minOnDemandInterval = 0
	s.setKeys(t, "key-1", "key-2")
	s.mu.Lock()
	s.delay = 300 * time.Millisecond
	s.mu.Unlock()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := lookupKey(v, "key-2"); err != nil {
				t.Errorf(errUnexpectedErr, err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := s.fetches.Load(); got != 2 {
		t.Fatalf("fetches = %d, want 2", got)
	}
}

func TestValidatorPicksUpRotatedKeyAfterInterval(t *testing.T) {
	s := newCountingJWKS(t, "key-1")
	v := newTestValidator(t, s.server.URL)
	v.jwksClient.minOnDemandInterval = time.Hour

	if err := lookupKey(v, "key-2"); err == nil {
		t.Fatal(errExpectedErr)
	}
	s.setKeys(t, "key-2")
	if err := lookupKey(v, "key-2"); err == nil {
		t.Fatal("expected no refresh within the interval")
	}

	// Age the previous refresh past the interval instead of sleeping.
	v.jwksClient.lastOnDemand = time.Now().Add(-2 * time.Hour)

	if err := lookupKey(v, "key-2"); err != nil {
		t.Fatalf(errUnexpectedErr, err)
	}
}

func TestJWKSClientEmptyKeySetKeepsCachedKeys(t *testing.T) {
	s := newCountingJWKS(t, "key-1")
	v := newTestValidator(t, s.server.URL)
	s.setKeys(t)

	if err := v.jwksClient.Refresh(); err == nil {
		t.Fatal(errExpectedErr)
	}
	if _, err := v.jwksClient.GetKey("key-1"); err != nil {
		t.Fatalf(errUnexpectedErr, err)
	}
}

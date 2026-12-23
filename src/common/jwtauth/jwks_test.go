package jwtauth

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestJWKSConfigSourceValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    map[string]any
		wantErr bool
	}{
		{"URL only", map[string]any{"enabled": true, "jwksUrl": "https://example.test/keys", "issuer": "issuer", "audience": "aud"}, false},
		{"file only", map[string]any{"enabled": true, "jwksFile": "keys.json", "issuer": "issuer", "audience": "aud"}, false},
		{"both", map[string]any{"enabled": true, "jwksUrl": "https://example.test/keys", "jwksFile": "keys.json", "issuer": "issuer", "audience": "aud"}, true},
		{"neither", map[string]any{"enabled": true, "issuer": "issuer", "audience": "aud"}, true},
		{"disabled", map[string]any{"enabled": false}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := utils.ParseConfig(tc.opts, new(Config)); (err != nil) != tc.wantErr {
				t.Fatalf("ParseConfig error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func writeTestJWKS(t *testing.T, path string, keys ...*MockJWKSServer) {
	t.Helper()
	set := JWKS{}
	for _, mock := range keys {
		set.Keys = append(set.Keys, JWK{Kid: mock.KID(), Kty: "RSA", Alg: "RS256", Use: "sig", N: encodeRSAModulus(mock.publicKey.N), E: encodeRSAExponent(mock.publicKey.E)})
	}
	data, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func newFileValidator(t *testing.T, path string) *Validator {
	t.Helper()
	v, err := NewValidator(&Config{Enabled: true, JWKsFile: path, JWKsRefreshInterval: time.Hour, Issuer: testIssuer, Audience: testAudience, AllowedAlgorithms: []string{"RS256"}}, slog.Default())
	if err != nil {
		t.Fatalf("NewValidator: %v", err)
	}
	t.Cleanup(func() { _ = v.Close() })
	return v
}

func TestValidatorFileJWKS(t *testing.T) {
	path := t.TempDir() + "/jwks.json"
	first := SetupMockJWKSServer(t)
	second := SetupMockJWKSServer(t)
	t.Cleanup(first.Close)
	t.Cleanup(second.Close)
	second.kid = "test-key-2"
	writeTestJWKS(t, path, first)
	validator := newFileValidator(t, path)
	claims := jwtgo.MapClaims{"iss": testIssuer, "aud": testAudience, "exp": time.Now().Add(time.Hour).Unix()}
	token, err := first.CreateValidToken(claims)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validator.ValidateToken(token); err != nil {
		t.Fatalf("valid file-backed token rejected: %v", err)
	}

	writeTestJWKS(t, path, second)
	validator.jwksClient.minOnDemandInterval = time.Millisecond
	rotated, err := second.CreateValidToken(claims)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validator.ValidateToken(rotated); err != nil {
		t.Fatalf("rotated key not loaded on unknown kid: %v", err)
	}
	if _, err := validator.ValidateToken(token); err == nil {
		t.Fatal("token of a removed key still accepted after reload")
	}

	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := validator.jwksClient.Refresh(); err == nil {
		t.Fatal("expected reload error after broken file")
	}
	if _, err := validator.ValidateToken(rotated); err != nil {
		t.Fatalf("cached key lost after broken file: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := validator.jwksClient.Refresh(); err == nil {
		t.Fatal("expected reload error after file removal")
	}
	if _, err := validator.ValidateToken(rotated); err != nil {
		t.Fatalf("cached key lost after file removal: %v", err)
	}
}

func TestValidatorFileJWKSStartupErrors(t *testing.T) {
	path := t.TempDir() + "/jwks.json"
	for _, tc := range []struct {
		name, contents string
		missing        bool
	}{
		{name: "missing file", missing: true}, {name: "invalid JSON", contents: "{"}, {name: "empty key set", contents: `{"keys":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.missing {
				_ = os.Remove(path)
			} else if err := os.WriteFile(path, []byte(tc.contents), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := NewValidator(&Config{Enabled: true, JWKsFile: path, JWKsRefreshInterval: time.Hour}, slog.Default())
			if err == nil {
				t.Fatal("expected startup error")
			}
		})
	}
}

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

package main

import (
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

// startAuthSource starts a source that acknowledges every event, and returns its URL.
func startAuthSource(t *testing.T, options map[string]any) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	options["address"], options["method"], options["path"] = address, "POST", "/event"
	cfg := new(SourceConfig)
	require.NoError(t, utils.ParseConfig(options, cfg))
	source, err := NewSource(cfg)
	require.NoError(t, err)
	events, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	go func() {
		for event := range events {
			_ = event.Ack(nil) //nolint:errcheck // the caller sees a missing response
		}
	}()
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	return "http://" + address + "/event"
}

func postEvent(t *testing.T, url string, headers map[string]string) *http.Response {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader("event"))
	require.NoError(t, err)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response
}

func TestHTTPSourceTokenAuthentication(t *testing.T) {
	t.Setenv("HTTP_TEST_TOKEN", "second")
	for name, tc := range map[string]struct {
		auth      map[string]any
		header    string
		prefix    string
		challenge string
	}{
		"bearer":            {auth: map[string]any{"type": "bearer"}, header: "Authorization", prefix: "Bearer ", challenge: `Bearer realm="Events Bridge"`},
		"API key":           {auth: map[string]any{"type": "apikey"}, header: "X-API-Key"},
		"API key in header": {auth: map[string]any{"type": "apikey", "headerName": "X-Custom"}, header: "X-Custom"},
	} {
		t.Run(name, func(t *testing.T) {
			tc.auth["enabled"], tc.auth["tokens"] = true, []string{"first", "env:HTTP_TEST_TOKEN"}
			url := startAuthSource(t, map[string]any{"auth": tc.auth})
			for _, token := range []string{"first", "second"} {
				require.Equal(t, http.StatusAccepted, postEvent(t, url, map[string]string{tc.header: tc.prefix + token}).StatusCode)
			}
			for label, headers := range map[string]map[string]string{
				"missing":             nil,
				"empty":               {tc.header: tc.prefix},
				"wrong":               {tc.header: tc.prefix + "other"},
				"prefix of a token":   {tc.header: tc.prefix + "firs"},
				"secret reference":    {tc.header: tc.prefix + "env:HTTP_TEST_TOKEN"},
				"in another header":   {"X-Other": tc.prefix + "first"},
				"with a wrong scheme": {tc.header: "Basic first"},
			} {
				response := postEvent(t, url, headers)
				require.Equal(t, http.StatusUnauthorized, response.StatusCode, label)
				require.Equal(t, tc.challenge, response.Header.Get("WWW-Authenticate"), label)
			}
		})
	}
}

func TestHTTPSourceJWTAuthentication(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	t.Cleanup(jwks.Close)
	url := startAuthSource(t, map[string]any{"jwt": map[string]any{"enabled": true, "jwksUrl": jwks.URL(), "issuer": "issuer", "audience": "audience", "clockSkew": "1s"}})
	token := func(expiry time.Time) string {
		value, err := jwks.CreateValidToken(jwtgo.MapClaims{"iss": "issuer", "aud": "audience", "exp": expiry.Unix()})
		require.NoError(t, err)
		return "Bearer " + value
	}
	require.Equal(t, http.StatusAccepted, postEvent(t, url, map[string]string{"Authorization": token(time.Now().Add(time.Hour))}).StatusCode)
	require.Equal(t, http.StatusUnauthorized, postEvent(t, url, map[string]string{"Authorization": token(time.Now().Add(-time.Hour))}).StatusCode)
	require.Equal(t, http.StatusUnauthorized, postEvent(t, url, nil).StatusCode)
}

func TestHTTPSourceRefusesAuthThatIsNotEnabled(t *testing.T) {
	for name, auth := range map[string]map[string]any{
		"bearer":              {"type": "bearer", "tokens": []string{"token"}},
		"basic":               {"type": "basic", "username": "user", "password": "password"},
		"tokens only":         {"tokens": []string{"token"}},
		"explicitly disabled": {"enabled": false, "type": "bearer", "tokens": []string{"token"}},
	} {
		t.Run(name, func(t *testing.T) {
			err := utils.ParseConfig(map[string]any{"address": "127.0.0.1:0", "auth": auth}, new(SourceConfig))
			require.ErrorContains(t, err, "auth.enabled")
		})
	}
	for _, auth := range []map[string]any{nil, {}, {"enabled": false}} {
		require.NoError(t, utils.ParseConfig(map[string]any{"address": "127.0.0.1:0", "auth": auth}, new(SourceConfig)))
	}
}

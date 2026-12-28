package main

import (
	"strings"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestNATSSourceRejectsJWTFailOnError(t *testing.T) {
	cfg := NewSourceConfig()
	err := utils.ParseConfig(map[string]any{"address": "nats://127.0.0.1:4222", "subject": "events", "jwt": map[string]any{"failOnError": true}}, cfg)
	if err == nil || !strings.Contains(err.Error(), "failOnError") {
		t.Fatalf("ParseConfig error = %v, want error naming failOnError", err)
	}
}

func TestNATSSourceMinimalJWTConfig(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	token, err := jwks.CreateValidToken(jwtgo.MapClaims{"iss": "issuer", "aud": "audience", "sub": "user", "exp": time.Now().Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, subjectKey string
		extra            map[string]any
	}{
		{name: "default claim prefix", subjectKey: "eb-jwt-sub"},
		{name: "empty claim prefix", subjectKey: "sub", extra: map[string]any{"claimPrefix": ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jwt := map[string]any{"enabled": true, "jwksUrl": jwks.URL(), "issuer": "issuer", "audience": "audience"}
			for k, v := range tc.extra {
				jwt[k] = v
			}
			opts := map[string]any{"address": "nats://127.0.0.1:4222", "subject": "events", "jwt": jwt}
			cfg := new(SourceConfig)
			if err := utils.ParseConfig(opts, cfg); err != nil {
				t.Fatalf("ParseConfig: %v", err)
			}
			source, err := NewSource(cfg)
			if err != nil {
				t.Fatalf("NewSource: %v", err)
			}
			auth := source.(*NATSSource).jwtAuth
			defer func() { _ = auth.Close() }()

			result := auth.Authenticate(map[string]string{"authorization": "Bearer " + token})
			if !result.Verified {
				t.Fatalf("token rejected: %v", result.Error)
			}
			if got := result.Metadata[tc.subjectKey]; got != "user" {
				t.Fatalf("metadata[%q] = %q, want %q (metadata %v)", tc.subjectKey, got, "user", result.Metadata)
			}
		})
	}
}

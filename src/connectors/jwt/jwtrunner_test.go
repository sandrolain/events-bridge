package main

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestJWTRunner_Process(t *testing.T) {
	mockServer := jwtauth.SetupMockJWKSServer(t)
	defer mockServer.Close()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelError,
	}))

	cfg := &RunnerConfig{
		Config: jwtauth.Config{
			Enabled:             true,
			TokenMetadataKey:    "authorization",
			TokenPrefix:         "Bearer ",
			JWKsURL:             mockServer.URL(),
			JWKsRefreshInterval: 1 * time.Hour,
			Issuer:              "https://test.example.com",
			Audience:            "test-audience",
			AllowedAlgorithms:   []string{"RS256"},
			ClockSkew:           60 * time.Second,
			ClaimPrefix:         "jwt_",
		},
		FailOnError: true,
	}

	authenticator, err := jwtauth.NewAuthenticator(&cfg.Config, logger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer func() {
		if err := authenticator.Close(); err != nil {
			t.Logf("failed to close authenticator: %v", err)
		}
	}()

	runner := &JWTRunner{
		cfg:           cfg,
		slog:          logger,
		authenticator: authenticator,
	}

	t.Run("valid token", func(t *testing.T) {
		claims := jwtgo.MapClaims{
			"iss":   "https://test.example.com",
			"aud":   "test-audience",
			"sub":   "test-user",
			"email": "test@example.com",
			"exp":   time.Now().Add(1 * time.Hour).Unix(),
			"iat":   time.Now().Unix(),
		}

		token, err := mockServer.CreateValidToken(claims)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		stub := testutil.NewAdapter(
			[]byte("test data"),
			map[string]string{
				"authorization": "Bearer " + token,
			},
		)
		msg := message.NewRunnerMessage(stub)

		err = runner.Process(context.Background(), message.NewRunnerInput(msg))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		metadata, _ := msg.GetMetadata()
		if metadata["jwt_verified"] != "true" {
			t.Error("expected jwt_verified to be true")
		}

		if metadata["jwt_sub"] != "test-user" {
			t.Errorf("expected jwt_sub to be 'test-user', got %v", metadata["jwt_sub"])
		}
	})

	t.Run("invalid token", func(t *testing.T) {
		stub := testutil.NewAdapter(
			[]byte("test data"),
			map[string]string{
				"authorization": "Bearer invalid-token",
			},
		)
		msg := message.NewRunnerMessage(stub)

		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		if err == nil {
			t.Error("expected error but got none")
		}
	})

	t.Run("missing token", func(t *testing.T) {
		stub := testutil.NewAdapter(
			[]byte("test data"),
			map[string]string{},
		)
		msg := message.NewRunnerMessage(stub)

		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		if err == nil {
			t.Error("expected error but got none")
		}
	})
}

func TestNewRunnerConfig(t *testing.T) {
	for _, tc := range []struct {
		name        string
		failOnError any
		want        bool
	}{
		{name: "default", want: true},
		{name: "explicit false", failOnError: false, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewRunnerConfig().(*RunnerConfig)
			opts := map[string]any{"issuer": "issuer"}
			if tc.failOnError != nil {
				opts["failOnError"] = tc.failOnError
			}
			if err := utils.ParseConfig(opts, cfg); err != nil {
				t.Fatalf("ParseConfig: %v", err)
			}
			if cfg.FailOnError != tc.want {
				t.Errorf("FailOnError = %t, want %t", cfg.FailOnError, tc.want)
			}
			if cfg.ClaimPrefix != "eb-jwt-" {
				t.Errorf("ClaimPrefix = %q, want eb-jwt-", cfg.ClaimPrefix)
			}
			if cfg.ClockSkew != time.Minute {
				t.Errorf("ClockSkew = %s, want 1m", cfg.ClockSkew)
			}
			wantAlgorithms := []string{"RS256", "RS384", "RS512", "ES256", "ES384", "ES512"}
			if !slices.Equal(cfg.AllowedAlgorithms, wantAlgorithms) {
				t.Errorf("AllowedAlgorithms = %v, want %v", cfg.AllowedAlgorithms, wantAlgorithms)
			}
		})
	}

	cfg := NewRunnerConfig().(*RunnerConfig)
	err := utils.ParseConfig(map[string]any{"enabled": true, "jwksUrl": "https://example.com/jwks"}, cfg)
	if err == nil || !strings.Contains(err.Error(), "Issuer") {
		t.Errorf("ParseConfig without issuer error = %v, want error naming Issuer", err)
	}
}

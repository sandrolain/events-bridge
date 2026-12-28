package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func TestRunnerCanRebuildAfterClose(t *testing.T) {
	jwksPath := filepath.Join(t.TempDir(), "jwks.json")
	require.NoError(t, os.WriteFile(jwksPath, lifecycleJWKS(t), 0o600))
	baseline := runtime.NumGoroutine()
	cfg := &RunnerConfig{Config: jwtauth.Config{Enabled: true, JWKsFile: jwksPath, TokenMetadataKey: "authorization", Issuer: "issuer", Audience: "aud", JWKsRefreshInterval: time.Hour}, FailOnError: false}
	for i := 0; i < 3; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("data"), map[string]string{"authorization": "Bearer invalid"}))
		require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
		require.NoError(t, runner.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

func lifecycleJWKS(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	data, err := json.Marshal(map[string]any{"keys": []any{map[string]string{
		"kid": "lifecycle", "kty": "RSA", "alg": "RS256", "use": "sig",
		"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	require.NoError(t, err)
	return data
}

package main

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSourceCanRebuildAfterCloseWithoutDrainingMessages(t *testing.T) {
	jwksPath := filepath.Join(t.TempDir(), "jwks.json")
	require.NoError(t, os.WriteFile(jwksPath, lifecycleJWKS(t), 0o600))
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := probe.Addr().String()
	require.NoError(t, probe.Close())
	baseline := runtime.NumGoroutine()
	cfg := testConfig()
	cfg.JWT.JWKsURL = ""
	cfg.JWT.JWKsFile = jwksPath
	cfg.Address = address

	for i := 0; i < 3; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		_, err = source.Produce(t.Context(), 0)
		require.NoError(t, err)
		require.NoError(t, source.Close())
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

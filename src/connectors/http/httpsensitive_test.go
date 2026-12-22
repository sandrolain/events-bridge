package main

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestHTTPSourceSensitiveMetadataKeys(t *testing.T) {
	cfg := &SourceConfig{
		Auth: AuthConfig{Type: "apikey", HeaderName: "X-Custom-Key"},
		JWT:  &jwtauth.Config{Enabled: true, TokenMetadataKey: "x-jwt"},
	}
	require.ElementsMatch(t, []string{"X-Custom-Key", "x-jwt"}, (&HTTPSource{cfg: cfg}).sensitiveMetadataKeys())

	cfg = &SourceConfig{Auth: AuthConfig{Type: "bearer", HeaderName: "X-Custom-Key"}}
	require.Empty(t, (&HTTPSource{cfg: cfg}).sensitiveMetadataKeys())
}

func TestHTTPFailureRecordDropsConfiguredAPIKeyHeader(t *testing.T) {
	msg := &HTTPMessage{
		request: &message.HTTPRequest{ID: []byte("req-1"), Body: []byte("payload")},
		done:    make(chan message.ResponseStatus, 1),
		metadata: map[string]string{
			"x-custom-key":  "secret-key",
			"x-jwt":         "token",
			"authorization": "Bearer secret",
			"x-trace-tag":   "kept",
		},
		sensitive: []string{"X-Custom-Key", "x-jwt"},
	}
	runner := message.NewRunnerMessage(msg)

	record, err := message.NewFailureRecord(runner, map[string]string{"eb.error.class": "transient"})
	require.NoError(t, err)

	meta, err := record.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-trace-tag": "kept", "eb.error.class": "transient"}, meta)
	sourceMeta, err := record.GetSourceMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-trace-tag": "kept"}, sourceMeta)

	// The normal pipeline still sees the request headers.
	pipeline, err := runner.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, "secret-key", pipeline["x-custom-key"])
}

func TestHTTPMessageSensitiveKeysAreCopied(t *testing.T) {
	msg := &HTTPMessage{sensitive: []string{"X-Custom-Key"}}
	keys := msg.SensitiveMetadataKeys()
	keys[0] = "changed"
	require.Equal(t, []string{"X-Custom-Key"}, msg.SensitiveMetadataKeys())
}

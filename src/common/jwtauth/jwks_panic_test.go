package jwtauth

import (
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJWKSRefreshPanicDoesNotStopFollowingRefresh(t *testing.T) {
	client := &JWKSClient{slog: slog.New(slog.NewTextHandler(io.Discard, nil))}
	calls := 0
	client.runRefresh(func() error {
		calls++
		panic("refresh panic")
	})
	client.runRefresh(func() error {
		calls++
		return nil
	})
	require.Equal(t, 2, calls)
}

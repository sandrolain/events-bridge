package main

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSetupLoggingFiltersByLevel(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	levels := []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError}
	for name, minimum := range map[string]slog.Level{
		"":        slog.LevelInfo,
		"debug":   slog.LevelDebug,
		" INFO ":  slog.LevelInfo,
		"warn":    slog.LevelWarn,
		"Warning": slog.LevelWarn,
		"error":   slog.LevelError,
	} {
		t.Run(name, func(t *testing.T) {
			var output bytes.Buffer
			_, err := setupLogging(&output, name)
			require.NoError(t, err)
			for _, level := range levels {
				output.Reset()
				slog.Log(t.Context(), level, "probe")
				require.Equal(t, level >= minimum, output.Len() > 0, "level %s", level)
			}
		})
	}
}

func TestSetupLoggingRejectsUnknownLevel(t *testing.T) {
	_, err := setupLogging(&bytes.Buffer{}, "verbose")
	require.ErrorContains(t, err, "LOG_LEVEL")
}

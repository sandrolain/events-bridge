package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProcessOutputLimitFailsEvent(t *testing.T) {
	t.Parallel()

	cfg := &RunnerConfig{
		Path:           getTestAssetPath("floodrunner.wasm"),
		Timeout:        30 * time.Second,
		Format:         "evbf",
		MaxOutputBytes: 1 << 20,
	}
	runner, err := NewRunner(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()

	err = processBounded(t, runner, createTestMessage(), 30*time.Second)
	require.Error(t, err, "a module that writes past maxOutputBytes must fail the event")
	require.ErrorContains(t, err, "maxOutputBytes")
	require.ErrorContains(t, err, "1048576")
}

func TestNewRunnerDefaultsMaxOutputBytes(t *testing.T) {
	t.Parallel()

	runner, err := NewRunner(&RunnerConfig{Path: getTestAssetPath(testWasmFile), Timeout: time.Second, Format: "evbf"})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()
	require.Equal(t, int64(10<<20), runner.(*WasmRunner).cfg.MaxOutputBytes)
}

func TestLimitedOutputRejectsWritesBeyondLimit(t *testing.T) {
	out := &limitedOutput{limit: 10}
	n, err := out.Write([]byte("123456"))
	require.NoError(t, err)
	require.Equal(t, 6, n)

	_, err = out.Write([]byte("789012"))
	require.Error(t, err)
	require.True(t, out.exceeded())
	require.Equal(t, "123456", out.String(), "a rejected write must not be kept")
}

// Stderr without a newline must not grow the buffer without bound: long lines are logged in parts.
func TestLogWriterLogsLongLinesInParts(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	w := &logWriter{logger: logger, level: slog.LevelError}

	const size = 1 << 20
	_, err := w.Write([]byte(strings.Repeat("x", size)))
	require.NoError(t, err)
	require.LessOrEqual(t, w.buf.Len(), 64<<10, "the pending line must stay bounded")
	_, err = w.Write([]byte("\n"))
	require.NoError(t, err)

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	logged := 0
	for _, line := range lines {
		require.LessOrEqual(t, len(line), 64<<10+256, "a log line must hold a bounded part of the output")
		logged += strings.Count(line, "x")
	}
	require.Equal(t, size, logged, "no output may be dropped")
	require.GreaterOrEqual(t, len(lines), size/(64<<10))
}

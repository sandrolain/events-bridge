package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func TestES5EvaluationPanicIsRepanickedByProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "script.js")
	require.NoError(t, os.WriteFile(path, []byte("true;"), 0o600))
	raw, err := NewRunner(&RunnerConfig{Path: path, Timeout: time.Second, MaxCallStackSize: 100, MaxIterations: 100})
	require.NoError(t, err)
	runner := raw.(*ES5Runner)
	runner.program = nil
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"value": 42}`), nil))
	require.Panics(t, func() { _ = runner.Process(context.Background(), message.NewRunnerInput(msg)) })
}

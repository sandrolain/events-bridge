package main

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestRunnerCanRebuildAfterClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	cfg := &RunnerConfig{Path: getTestAssetPath(testWasmFile), Timeout: 5 * time.Second, Format: "evbf"}
	for i := 0; i < 3; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		msg := createTestMessage()
		require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
		require.NoError(t, runner.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

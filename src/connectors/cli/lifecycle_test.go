package main

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestSourceAndRunnerCanRebuildAfterClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	sourceCfg := &SourceConfig{Command: "sh", Args: []string{"-c", `printf '{"metadata":{},"data":"x"}\n' >&3; sleep 2`}, UseShell: true, Timeout: time.Second, Format: "json", MetadataKey: "metadata", DataKey: "data"}
	for i := 0; i < 3; i++ {
		source, err := NewSource(sourceCfg)
		require.NoError(t, err)
		_, err = source.Produce(context.Background(), 0)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- source.Close() }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("Close blocked with an unread message channel")
		}

		runner, err := NewRunner(&RunnerConfig{Command: "sh", Args: []string{"-c", "cat >&3"}, UseShell: true, Timeout: time.Second, Format: "evbf"})
		require.NoError(t, err)
		msg := message.NewRunnerMessage(&mockSourceMessage{id: []byte("id"), metadata: map[string]string{}, data: []byte("payload")})
		require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
		require.NoError(t, runner.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

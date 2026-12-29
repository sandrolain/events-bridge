package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

// metadataFailingSource fails to read metadata, to check that metadata errors are not permanent.
type metadataFailingSource struct {
	*testutil.Adapter
}

func (metadataFailingSource) GetMetadata() (map[string]string, error) {
	return nil, errors.New("metadata store unavailable")
}

func newJSONataRunnerForTest(t *testing.T, cfg *RunnerConfig) *JSONataRunner {
	t.Helper()
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	runner, err := NewRunner(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runner.Close()) })
	return runner.(*JSONataRunner)
}

func TestJSONataOversizedInputIsPermanent(t *testing.T) {
	runner := newJSONataRunnerForTest(t, &RunnerConfig{Expression: "$.name", MaxInputBytes: 8})
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"name":"Alice"}`), nil))

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	require.Error(t, err)
	require.True(t, message.IsPermanent(err))
	require.Contains(t, err.Error(), "exceeds maxInputBytes (8 bytes)")
}

func TestJSONataUndecodableInputIsPermanent(t *testing.T) {
	runner := newJSONataRunnerForTest(t, &RunnerConfig{Expression: "$.name"})
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{not json`), nil))

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	require.Error(t, err)
	require.True(t, message.IsPermanent(err))
	require.Contains(t, err.Error(), "failed to unmarshal message data")
}

func TestJSONataOtherFailuresAreNotPermanent(t *testing.T) {
	t.Run("evaluation error", func(t *testing.T) {
		runner := newJSONataRunnerForTest(t, &RunnerConfig{Expression: `$error("boom")`})
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"name":"Alice"}`), nil))
		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		require.Contains(t, err.Error(), "jsonata evaluation error")
		require.False(t, message.IsPermanent(err))
	})
	t.Run("output size", func(t *testing.T) {
		runner := newJSONataRunnerForTest(t, &RunnerConfig{Expression: "$.name", MaxOutputBytes: 2})
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"name":"Alice"}`), nil))
		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		require.Contains(t, err.Error(), "output size")
		require.False(t, message.IsPermanent(err))
	})
	t.Run("metadata read", func(t *testing.T) {
		runner := newJSONataRunnerForTest(t, &RunnerConfig{Expression: "$.name"})
		msg := message.NewRunnerMessage(metadataFailingSource{testutil.NewAdapter([]byte(`{"name":"Alice"}`), nil)})
		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		require.Contains(t, err.Error(), "failed to get message metadata and data")
		require.False(t, message.IsPermanent(err))
	})
	t.Run("cancelled context", func(t *testing.T) {
		runner := newJSONataRunnerForTest(t, &RunnerConfig{Expression: "$.name"})
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"name":"Alice"}`), nil))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := runner.Process(ctx, message.NewRunnerInput(msg))
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, message.IsPermanent(err))
	})
}

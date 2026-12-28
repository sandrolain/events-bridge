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

func newExprRunnerForTest(t *testing.T, cfg *ExprRunnerConfig) *ExprRunner {
	t.Helper()
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	runner, err := NewRunner(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runner.Close()) })
	return runner.(*ExprRunner)
}

func TestExprOversizedInputIsPermanent(t *testing.T) {
	runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: "data.value == 42", MaxInputBytes: 8})
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"value": 42}`), nil))

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	require.Error(t, err)
	require.True(t, message.IsPermanent(err))
	require.Contains(t, err.Error(), "exceeds maximum allowed (8 bytes)")
}

func TestExprUndecodableInputIsPermanent(t *testing.T) {
	runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: "data.value == 42"})
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`not json`), nil))

	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	require.Error(t, err)
	require.True(t, message.IsPermanent(err))
	require.Contains(t, err.Error(), "failed to unmarshal input data")
}

func TestExprOtherFailuresAreNotPermanent(t *testing.T) {
	t.Run("evaluation error", func(t *testing.T) {
		runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: `data.value + "x"`})
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"value": 42}`), nil))
		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		require.Contains(t, err.Error(), "expr execution error")
		require.False(t, message.IsPermanent(err))
	})
	t.Run("output size", func(t *testing.T) {
		runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: "data.value == 42", MaxOutputBytes: 2})
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"value": 42}`), nil))
		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		require.Contains(t, err.Error(), "output data size")
		require.False(t, message.IsPermanent(err))
	})
	t.Run("metadata read", func(t *testing.T) {
		runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: "data.value == 42"})
		msg := message.NewRunnerMessage(metadataFailingSource{testutil.NewAdapter([]byte(`{"value": 42}`), nil)})
		err := runner.Process(context.Background(), message.NewRunnerInput(msg))
		require.Contains(t, err.Error(), "failed to get metadata and data")
		require.False(t, message.IsPermanent(err))
	})
	t.Run("cancelled context", func(t *testing.T) {
		runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: "data.value == 42"})
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"value": 42}`), nil))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := runner.Process(ctx, message.NewRunnerInput(msg))
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, message.IsPermanent(err))
	})
}

func TestExprEvaluationPanicIsRepanickedByProcess(t *testing.T) {
	runner := newExprRunnerForTest(t, &ExprRunnerConfig{Expression: "data.value == 42"})
	runner.eval = nil
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"value": 42}`), nil))
	require.Panics(t, func() { _ = runner.Process(context.Background(), message.NewRunnerInput(msg)) })
}

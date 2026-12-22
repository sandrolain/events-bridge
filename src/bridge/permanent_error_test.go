package bridge

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

var fastRetry = connectors.RunnerRetryConfig{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}

func TestCallRunnerWithRetryStopsOnPermanentError(t *testing.T) {
	runner := &deliveryRunner{process: failWith(message.Permanent(errors.New("bad payload")))}
	b := &EventsBridge{logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))

	err := b.callRunnerWithRetry(context.Background(), msg, 0, "test", runner, fastRetry)
	require.True(t, message.IsPermanent(err))
	require.EqualError(t, err, "bad payload")
	require.Equal(t, int32(1), runner.calls.Load(), "permanent error must not be retried")
}

func TestCallRunnerWithRetryStillRetriesTransientError(t *testing.T) {
	runner := &deliveryRunner{process: failWith(errors.New("flaky"))}
	b := &EventsBridge{logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))

	err := b.callRunnerWithRetry(context.Background(), msg, 0, "test", runner, fastRetry)
	require.Error(t, err)
	require.False(t, message.IsPermanent(err))
	require.Equal(t, int32(3), runner.calls.Load())
}

func TestPermanentWrappedErrorStopsRetry(t *testing.T) {
	runner := &deliveryRunner{process: failWith(fmt.Errorf("runner: %w", message.Permanent(errors.New("too big"))))}
	b := &EventsBridge{logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))

	err := b.callRunnerWithRetry(context.Background(), msg, 0, "test", runner, fastRetry)
	require.True(t, message.IsPermanent(err))
	require.Equal(t, int32(1), runner.calls.Load())
}

func TestPermanentErrorWithoutOnFailureIsNakedWithoutRetry(t *testing.T) {
	mainRunner := &deliveryRunner{process: failWith(message.Permanent(errors.New("bad payload")))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, &deliveryRunner{})
	f.bridge.onFailureRunners = nil

	_, keep, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner,
		connectors.RunnerConfig{Type: "main", Retry: fastRetry}, nil, nil)
	require.NoError(t, err)
	require.False(t, keep)
	require.Equal(t, int32(1), mainRunner.calls.Load(), "permanent error must not be retried")
	require.Equal(t, 0, f.source.AckCalls)
	require.Equal(t, 1, f.source.NakCalls)
	require.Empty(t, f.counter.got(), "no failure destination outcome without onFailure")
}

func TestPermanentDestinationErrorIsNotRetried(t *testing.T) {
	dest := &deliveryRunner{process: failWith(message.Permanent(errors.New("destination rejects record")))}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.onFailureRunners[0].Config.Retry = fastRetry

	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int32(1), dest.calls.Load(), "permanent destination error must not be retried")
	require.Equal(t, 0, f.source.AckCalls)
	require.Equal(t, 1, f.source.NakCalls)
	require.Equal(t, []string{"failed"}, f.counter.got())
}

func TestFailureRecordErrorClassFollowsMarker(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{name: "permanent marker", err: message.Permanent(errors.New("bad")), want: "permanent"},
		{name: "wrapped permanent marker", err: fmt.Errorf("ctx: %w", message.Permanent(errors.New("bad"))), want: "permanent"},
		{name: "plain error", err: errors.New("flaky"), want: "transient"},
		{name: "deadline", err: context.DeadlineExceeded, want: "transient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := &deliveryRunner{}
			mainRunner := &deliveryRunner{process: failWith(tc.err)}
			f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)

			_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, dest.lastInput(t).metadata["eb.error.class"])
		})
	}
}

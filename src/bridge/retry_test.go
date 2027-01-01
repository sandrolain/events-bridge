package bridge

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

type retryRunnerFunc func(context.Context, *message.RunnerInput) error

func (f retryRunnerFunc) Process(ctx context.Context, input *message.RunnerInput) error {
	return f(ctx, input)
}
func (retryRunnerFunc) Close() error { return nil }

type retryDeadlineSource struct {
	*testutil.Adapter
	deadline time.Time
}

func (s *retryDeadlineSource) GetRequestDeadline() (time.Time, bool) {
	return s.deadline, !s.deadline.IsZero()
}

// fixedWait fails with a wait request equal to maxDelay, so the random retry delay becomes exact.
func fixedWait(err error, maxDelay time.Duration) error { return message.RetryAfter(err, maxDelay) }

func retryMessage(deadline time.Time) *message.RunnerMessage {
	return message.NewRunnerMessage(&retryDeadlineSource{Adapter: testutil.NewAdapter([]byte("event"), nil), deadline: deadline})
}

func runRetry(ctx context.Context, msg *message.RunnerMessage, runner connectors.Runner, cfg connectors.RunnerRetryConfig) error {
	b := &EventsBridge{logger: newTestLogger()}
	return b.callRunnerWithRetry(ctx, msg, 0, "test", runner, cfg)
}

func TestRetryMaxElapsedAllowsRecoveryBeforeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		start := time.Now()
		err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			if calls == 1 {
				return fixedWait(errors.New("temporary"), 3*time.Second)
			}
			return nil
		}), connectors.RunnerRetryConfig{MaxDelay: 3 * time.Second, MaxElapsed: 10 * time.Second})
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.Equal(t, 3*time.Second, time.Since(start))
	})
}

func TestRetryMaxElapsedMakesFinalCallAtLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		var callTimes []time.Duration
		start := time.Now()
		lastErr := errors.New("temporary")
		err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			callTimes = append(callTimes, time.Since(start))
			return fixedWait(lastErr, 3*time.Second)
		}), connectors.RunnerRetryConfig{MaxDelay: 3 * time.Second, MaxElapsed: 10 * time.Second})
		require.ErrorIs(t, err, lastErr)
		require.Equal(t, []time.Duration{0, 3 * time.Second, 6 * time.Second, 9 * time.Second, 10 * time.Second}, callTimes)
	})
}

func TestRetryPermanentErrorStopsImmediately(t *testing.T) {
	calls := 0
	permanent := message.Permanent(errors.New("permanent"))
	err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
		calls++
		return permanent
	}), connectors.RunnerRetryConfig{MaxElapsed: time.Minute})
	require.ErrorIs(t, err, permanent)
	require.Equal(t, 1, calls)
}

func TestRetryCancellationDuringWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		calls := 0
		err := runRetry(ctx, retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			return fixedWait(errors.New("temporary"), 2*time.Second)
		}), connectors.RunnerRetryConfig{MaxDelay: 2 * time.Second, MaxElapsed: time.Minute})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, calls)
	})
}

func TestRetryBothLimitsUsesFirstReached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		lastErr := errors.New("temporary")
		err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			return lastErr
		}), connectors.RunnerRetryConfig{MaxAttempts: 2, InitialDelay: time.Second, MaxElapsed: time.Minute})
		require.ErrorIs(t, err, lastErr)
		require.Equal(t, 2, calls)
	})
	// With unlimited attempts, the elapsed limit shortens the final wait and permits its final call.
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		lastErr := errors.New("temporary")
		err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			return fixedWait(lastErr, time.Second)
		}), connectors.RunnerRetryConfig{MaxDelay: time.Second, MaxElapsed: 2500 * time.Millisecond})
		require.ErrorIs(t, err, lastErr)
		require.Equal(t, 4, calls)
	})
}

func TestRetryWithoutMaxElapsedKeepsSingleAttemptDefault(t *testing.T) {
	calls := 0
	err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
		calls++
		return errors.New("temporary")
	}), connectors.RunnerRetryConfig{})
	require.Error(t, err)
	require.Equal(t, 1, calls)
}

func TestRetryStopsAtRequestDeadline(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deadline time.Duration
		wantWait time.Duration
	}{
		{name: "already passed", deadline: -time.Second},
		{name: "during wait", deadline: time.Second, wantWait: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				start := time.Now()
				lastErr := errors.New("runner failure")
				err := runRetry(context.Background(), retryMessage(time.Now().Add(tc.deadline)), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
					calls++
					return fixedWait(lastErr, 2*time.Second)
				}), connectors.RunnerRetryConfig{MaxDelay: 2 * time.Second, MaxElapsed: time.Minute})
				require.ErrorIs(t, err, lastErr)
				require.NotErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 1, calls)
				require.Equal(t, tc.wantWait, time.Since(start))
			})
		})
	}
}

func TestRetryAfterIsHonoredAndCappedAtMaxDelay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		retryAfter time.Duration
		wantWait   time.Duration
	}{
		{name: "honored", retryAfter: 2 * time.Second, wantWait: 2 * time.Second},
		{name: "capped", retryAfter: 10 * time.Second, wantWait: 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				start := time.Now()
				var secondCall time.Duration
				lastErr := errors.New("temporary")
				err := runRetry(context.Background(), retryMessage(time.Time{}), retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
					calls++
					if calls == 2 {
						secondCall = time.Since(start)
					}
					return message.RetryAfter(lastErr, tc.retryAfter)
				}), connectors.RunnerRetryConfig{MaxAttempts: 2, InitialDelay: time.Second, MaxDelay: 3 * time.Second})
				require.ErrorIs(t, err, lastErr)
				require.Equal(t, 2, calls)
				require.Equal(t, tc.wantWait, secondCall)
			})
		})
	}
}

func TestRetryElapsedLogFieldsAndUnlimitedAttemptsOmission(t *testing.T) {
	var output strings.Builder
	b := &EventsBridge{logger: slog.New(slog.NewTextHandler(&output, nil))}
	calls := 0
	_ = b.callRunnerWithRetry(context.Background(), retryMessage(time.Time{}), 0, "test", retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
		calls++
		if calls == 1 {
			return errors.New("temporary")
		}
		return nil
	}), connectors.RunnerRetryConfig{InitialDelay: time.Nanosecond, MaxElapsed: time.Second})
	require.Contains(t, output.String(), "elapsed=")
	require.Contains(t, output.String(), "max_elapsed=1s")
	require.NotContains(t, output.String(), "max_attempts=")
}

type waitingObserver struct {
	recordingObserver
	waiting []int64
}

func (o *waitingObserver) RunnerWaiting(_ int, _ string, delta int64) {
	o.waiting = append(o.waiting, delta)
}

func TestRetryReportsWaitingEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observer := &waitingObserver{}
		b := &EventsBridge{logger: newTestLogger(), metrics: observer}
		calls := 0
		runner := retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			calls++
			require.Len(t, observer.waiting, 2*(calls-1), "an event is not waiting during a call")
			return errors.New("temporary")
		})
		err := b.callRunnerWithRetry(context.Background(), retryMessage(time.Time{}), 0, "test", runner, connectors.RunnerRetryConfig{MaxAttempts: 3})
		require.Error(t, err)
		require.Equal(t, []int64{1, -1, 1, -1}, observer.waiting)

		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		calls, observer.waiting = 0, nil
		err = b.callRunnerWithRetry(ctx, retryMessage(time.Time{}), 0, "test", retryRunnerFunc(func(context.Context, *message.RunnerInput) error {
			return fixedWait(errors.New("temporary"), time.Minute)
		}), connectors.RunnerRetryConfig{MaxAttempts: 2, MaxDelay: time.Minute})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []int64{1, -1}, observer.waiting)
	})
}

package bridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

type faultTestSource struct {
	connectors.FaultGuard
	mode       string
	closeFault bool
}

func (s *faultTestSource) Produce(ctx context.Context, _ int) (<-chan *message.RunnerMessage, error) {
	ch := make(chan *message.RunnerMessage)
	go func() {
		defer close(ch)
		if s.mode != "restart" {
			go func() {
				defer s.Recover("source receive")
				if s.mode == "fail" {
					s.Fail("source receive", errors.New("private source error"))
				} else {
					panic("private source panic")
				}
			}()
		}
		<-ctx.Done()
	}()
	return ch, nil
}

func (s *faultTestSource) Close() error {
	if s.closeFault {
		s.Fail("source close", errors.New("late fault"))
	}
	return nil
}

type faultTestRunner struct {
	connectors.FaultGuard
	fail bool
}

func (r *faultTestRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	go func() {
		defer r.Recover("runner process")
		if r.fail {
			r.Fail("runner process", errors.New("private runner error"))
		} else {
			panic("private runner panic")
		}
	}()
	<-ctx.Done()
	return ctx.Err()
}

func (*faultTestRunner) Close() error { return nil }

func faultSupervisorConfig() *config.Config {
	cfg := testSupervisorConfig("faults")
	cfg.Restart = panicRestartConfig(1)
	return cfg
}

func TestSupervisorRestartsConnectorFaults(t *testing.T) {
	for _, mode := range []string{"source panic", "runner panic", "runner fail"} {
		t.Run(mode, func(t *testing.T) {
			cfg := faultSupervisorConfig()
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			builds := 0
			replacement := newSignalMessage()
			s, err := newSupervisor(cfg, logger, func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
				builds++
				if builds > 1 {
					return testSupervisorBridge(eventSource(message.NewRunnerMessage(replacement))), nil
				}
				b := testSupervisorBridge(&faultTestSource{mode: "restart"})
				switch mode {
				case "source panic":
					b.source = &faultTestSource{mode: "panic"}
				case "runner panic", "runner fail":
					b.source = eventSource(message.NewRunnerMessage(newSignalMessage()))
					b.runners = []RunnerItem{panicRunnerItem(&faultTestRunner{fail: mode == "runner fail"})}
				}
				return b, nil
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			run := make(chan error, 1)
			go func() { run <- s.Run(ctx) }()
			receivePanicTest(t, replacement.acked)
			cancel()
			runErr := receivePanicTest(t, run)
			require.True(t, runErr == nil || errors.Is(runErr, context.Canceled), runErr)
			require.NoError(t, s.Close())
			require.Equal(t, 2, builds)
		})
	}
}

func TestSupervisorConnectorFaultRestartLimit(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	builds := 0
	s, err := newSupervisor(faultSupervisorConfig(), logger, func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		builds++
		return testSupervisorBridge(&faultTestSource{mode: "fail"}), nil
	})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = s.Run(ctx)
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "restart limit exceeded"), err)
	require.Equal(t, 2, builds)
	require.NoError(t, s.Close())
}

func TestBridgeReturnsConnectorFaultWithoutSupervisor(t *testing.T) {
	bridge := testSupervisorBridge(&faultTestSource{mode: "fail"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := bridge.Run(ctx)
	require.ErrorAs(t, err, new(*PanicError))
	require.NoError(t, bridge.Close())
}

func TestBridgeIgnoresFaultsDuringClose(t *testing.T) {
	bridge := testSupervisorBridge(&faultTestSource{closeFault: true})
	require.NoError(t, bridge.Close())
}

// cancelHookContext runs onCancel inside the cancel function of a derived context, after that
// context is done and before cancel returns: context detaches from an AfterFunc parent there.
type cancelHookContext struct {
	context.Context
	done     chan struct{}
	onCancel func()
}

func (c *cancelHookContext) Done() <-chan struct{} { return c.done }

func (c *cancelHookContext) AfterFunc(func()) func() bool {
	return func() bool {
		c.onCancel()
		return true
	}
}

func TestBridgeReportsConnectorFaultBeforeRunReturns(t *testing.T) {
	bridge := testSupervisorBridge(&faultTestSource{mode: "fail"})
	reports := make(chan *PanicError, 1)
	bridge.onPanic = func(err *PanicError) { reports <- err }
	returned := make(chan struct{})
	// The fault handler stays inside cancel until Run has returned.
	ctx := &cancelHookContext{
		Context: context.Background(), done: make(chan struct{}),
		onCancel: func() { <-returned },
	}
	run := make(chan error, 1)
	go func() { run <- bridge.Run(ctx) }()

	require.ErrorIs(t, receivePanicTest(t, run), context.Canceled)
	reported := len(reports)
	close(returned)
	require.Equal(t, 1, reported, "Run returned before the fault was reported")
	require.NoError(t, bridge.Close())
}

type unavailableSource struct{ connectors.Source }

func (unavailableSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	return nil, errors.New("server is down")
}

func (unavailableSource) Close() error { return nil }

func TestSupervisorRetriesSourceStartAfterFault(t *testing.T) {
	for name, test := range map[string]struct {
		fault       bool // the first generation starts and then reports a fault
		unavailable int  // generations that cannot start
		builds      int
		message     string
	}{
		"recovers":             {fault: true, unavailable: 2, builds: 4},
		"limit exceeded":       {fault: true, unavailable: 9, builds: 4, message: "restart limit exceeded"},
		"first start is fatal": {unavailable: 9, builds: 1, message: "server is down"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testSupervisorConfig("faults")
			cfg.Restart = panicRestartConfig(3)
			builds, unavailable := 0, test.unavailable
			recovered := newSignalMessage()
			s, err := newSupervisor(cfg, slog.New(slog.DiscardHandler), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
				builds++
				switch {
				case test.fault && builds == 1:
					return testSupervisorBridge(&faultTestSource{mode: "fail"}), nil
				case unavailable > 0:
					unavailable--
					return testSupervisorBridge(unavailableSource{}), nil
				default:
					return testSupervisorBridge(eventSource(message.NewRunnerMessage(recovered))), nil
				}
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			run := make(chan error, 1)
			go func() { run <- s.Run(ctx) }()
			if test.message == "" {
				receivePanicTest(t, recovered.acked)
				cancel()
				receivePanicTest(t, run)
			} else {
				require.ErrorContains(t, receivePanicTest(t, run), test.message)
			}
			require.NoError(t, s.Close())
			require.Equal(t, test.builds, builds)
		})
	}
}

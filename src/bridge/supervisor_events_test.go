package bridge

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

const supervisorEventPayload = "supervisor event"

func supervisorEventConfig(t *testing.T, consumers ...string) *config.Config {
	t.Helper()
	cfg := testSupervisorConfig(append([]string{"producer"}, consumers...)...)
	cfg.Broker = &config.BrokerConfig{Path: filepath.Join(t.TempDir(), "events.db")}
	cfg.Restart = panicRestartConfig(1)
	options := map[string]any{"topic": "events"}
	cfg.Pipelines[0].Runners = []connectors.RunnerConfig{{Type: "emit", Options: options}}
	for i := 1; i < len(cfg.Pipelines); i++ {
		cfg.Pipelines[i].Source = connectors.SourceConfig{Type: "internal", Options: options}
	}
	return cfg
}

func supervisorEventBuilder(produce bool, consumerRunner func(string) connectors.Runner) bridgeBuilder {
	return func(cfg *config.Config, logger *slog.Logger, components *observabilityComponents, store *dedupStore, options ...bridgeOption) (*EventsBridge, error) {
		if cfg.Source.Type == internalSourceType {
			bridge, err := newEventsBridge(cfg, logger, components, store, false, options...)
			if err == nil && consumerRunner != nil {
				bridge.runners = []RunnerItem{panicRunnerItem(consumerRunner(bridge.pipeline))}
			}
			return bridge, err
		}

		source := eventSource()
		if produce {
			source = eventSource(message.NewRunnerMessage(testutil.NewAdapter([]byte(supervisorEventPayload), nil)))
		}
		bridge := testSupervisorBridge(source)
		bridge.cfg, bridge.logger = cfg, logger
		bridge.runners = make([]RunnerItem, len(cfg.Runners))
		for _, option := range options {
			option(bridge)
		}
		if err := bridge.initializeRunnerExpressions(); err != nil {
			return nil, err
		}
		if err := bridge.initializeRunners(); err != nil {
			return nil, err
		}
		return bridge, nil
	}
}

func runEventSupervisor(t *testing.T, s *Supervisor) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return done
}

// openEventSource sends one event and stays open until its context is done.
func openEventSource(event *message.RunnerMessage) *supervisorTestSource {
	return &supervisorTestSource{produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
		out := make(chan *message.RunnerMessage, 1)
		out <- event
		go func() {
			<-ctx.Done()
			close(out)
		}()
		return out, nil
	}}
}

func recordSupervisorEvent(received chan<- string) connectors.Runner {
	return pipelineTestRunner{process: func(input *message.RunnerInput) error {
		data, err := input.GetData()
		if err == nil {
			received <- string(data)
		}
		return err
	}}
}

func requireSupervisorQueueDrained(t *testing.T, s *Supervisor, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		stats := s.broker.Stats().Queues[name+"/events"]
		return stats.Pending == 0 && stats.Delayed == 0 && stats.Dead == 0
	}, 5*time.Second, 5*time.Millisecond)
}

func TestSupervisorEmitFanout(t *testing.T) {
	cfg := supervisorEventConfig(t, "first", "second")
	received := map[string]chan string{"first": make(chan string, 1), "second": make(chan string, 1)}
	s, err := newSupervisor(cfg, newTestLogger(), supervisorEventBuilder(true, func(name string) connectors.Runner {
		return recordSupervisorEvent(received[name])
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	done := runEventSupervisor(t, s)
	for name, events := range received {
		require.Equal(t, supervisorEventPayload, receivePanicTest(t, events), name)
		requireSupervisorQueueDrained(t, s, name)
	}
	require.NoError(t, s.Close())
	require.ErrorIs(t, receivePanicTest(t, done), context.Canceled)
}

type supervisorBlockedPanicRunner struct {
	connectors.FaultGuard
	release <-chan struct{}
	done    chan<- struct{}
}

func (r *supervisorBlockedPanicRunner) Process(context.Context, *message.RunnerInput) error {
	defer close(r.done)
	func() {
		defer r.Recover("test runner")
		panic("test runner panic")
	}()
	<-r.release
	return nil
}

func (*supervisorBlockedPanicRunner) Close() error { return nil }

func TestSupervisorInternalPanicRedelivery(t *testing.T) {
	for _, name := range []string{"normal", "abandoned"} {
		t.Run(name, func(t *testing.T) {
			cfg := supervisorEventConfig(t, "consumer")
			received := make(chan string, 1)
			release := make(chan struct{})
			oldDone := make(chan struct{})
			defer close(release)
			var builds atomic.Int32
			s, err := newSupervisor(cfg, newTestLogger(), supervisorEventBuilder(true, func(string) connectors.Runner {
				if builds.Add(1) > 1 {
					return recordSupervisorEvent(received)
				}
				if name == "abandoned" {
					return &supervisorBlockedPanicRunner{release: release, done: oldDone}
				}
				return pipelineTestRunner{process: func(*message.RunnerInput) error { panic("test runner panic") }}
			}))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			if name == "abandoned" {
				s.closeTimeout = 100 * time.Millisecond
				// The producer runs until shutdown, so it does not close under the short limit.
				s.bridges[0].source = openEventSource(message.NewRunnerMessage(testutil.NewAdapter([]byte(supervisorEventPayload), nil)))
			}
			done := runEventSupervisor(t, s)
			require.Equal(t, supervisorEventPayload, receivePanicTest(t, received))
			requireSupervisorQueueDrained(t, s, "consumer")
			require.EqualValues(t, 2, builds.Load())
			if name == "abandoned" {
				select {
				case <-oldDone:
					t.Fatal("old runner finished before replacement processed the event")
				default:
				}
				// Only the blocked generation needs the short limit. Healthy pipelines can take longer to close.
				s.closeTimeout = defaultSupervisorCloseTimeout
			}
			require.NoError(t, s.Close())
			require.ErrorIs(t, receivePanicTest(t, done), context.Canceled)
			require.Equal(t, name == "abandoned", s.cleanup.abandoned)
		})
	}
}

func TestSupervisorInternalPersistsPendingEvents(t *testing.T) {
	cfg := supervisorEventConfig(t, "consumer")
	s, err := newSupervisor(cfg, newTestLogger(), supervisorEventBuilder(true, nil))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	// Run only the producer so the event is pending when the supervisor closes.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.bridges[0].Run(ctx))
	require.Equal(t, 1, s.broker.Stats().Queues["consumer/events"].Pending)
	require.NoError(t, s.Close())

	received := make(chan string, 1)
	reopened, err := newSupervisor(cfg, newTestLogger(), supervisorEventBuilder(false, func(string) connectors.Runner {
		return recordSupervisorEvent(received)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	done := runEventSupervisor(t, reopened)
	require.Equal(t, supervisorEventPayload, receivePanicTest(t, received))
	requireSupervisorQueueDrained(t, reopened, "consumer")
	require.NoError(t, reopened.Close())
	require.ErrorIs(t, receivePanicTest(t, done), context.Canceled)
}

func TestSupervisorBrokerOpenFailure(t *testing.T) {
	cfg := supervisorEventConfig(t, "consumer")
	cfg.Broker.Path = t.TempDir()
	s, err := NewSupervisor(cfg, newTestLogger())
	require.Nil(t, s)
	require.ErrorContains(t, err, "open broker")
}

func TestSupervisorBrokerReleasedOnBridgeBuildFailure(t *testing.T) {
	cfg := supervisorEventConfig(t, "consumer")
	cfg.Pipelines = cfg.Pipelines[1:]
	broken := cfg.Pipelines[0]
	broken.Name = "broken"
	broken.Runners = []connectors.RunnerConfig{{Type: "emit"}}
	cfg.Pipelines = append(cfg.Pipelines, broken)
	s, err := NewSupervisor(cfg, newTestLogger())
	require.Nil(t, s)
	require.ErrorContains(t, err, `pipeline "broken"`)
	require.ErrorContains(t, err, "failed to create emit runner")

	reopened, err := broker.Open(context.Background(), broker.Options{Path: cfg.Broker.Path})
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
}

func TestSupervisorBrokerWarnsAboutUnsubscribedQueues(t *testing.T) {
	cfg := supervisorEventConfig(t, "consumer")
	s, err := newSupervisor(cfg, newTestLogger(), supervisorEventBuilder(true, nil))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.bridges[0].Run(ctx))
	require.NoError(t, s.Close())

	cfg.Pipelines = cfg.Pipelines[:1]
	cfg.Pipelines[0].Runners = nil
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	reopened, err := newSupervisor(cfg, logger, supervisorEventBuilder(false, nil))
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
	require.Contains(t, logs.String(), "level=WARN")
	require.Contains(t, logs.String(), "queues=[consumer/events]")
}

func TestSupervisorKeepsBrokerStatsUntilObservabilityShutdown(t *testing.T) {
	registered := true
	seenAtShutdown := false
	supervisor := &Supervisor{
		logger: slog.Default(),
		components: &observabilityComponents{shutdown: func() error {
			seenAtShutdown = registered
			return nil
		}},
		deregisterBrokerStats: func() { registered = false },
	}

	if err := supervisor.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !seenAtShutdown || registered {
		t.Fatalf("seen at shutdown = %v, still registered = %v", seenAtShutdown, registered)
	}
}

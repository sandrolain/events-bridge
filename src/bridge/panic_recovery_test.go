package bridge

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
	"github.com/stretchr/testify/require"
)

const panicFixtureValue = "private panic payload"

type lifecycleRecorder struct {
	telemetry.Observer
	restarts int
	states   []string
}

func (r *lifecycleRecorder) PipelineRestart(name string) {
	if name == "affected" {
		r.restarts++
	}
}
func (r *lifecycleRecorder) PipelineState(name, state string) {
	if name == "affected" {
		r.states = append(r.states, state)
	}
}

func panickingRunner(context.Context) error { panic(panicFixtureValue) }

func eventSource(events ...*message.RunnerMessage) *supervisorTestSource {
	return &supervisorTestSource{produce: func(context.Context) (<-chan *message.RunnerMessage, error) {
		out := make(chan *message.RunnerMessage, len(events))
		for _, event := range events {
			out <- event
		}
		close(out)
		return out, nil
	}}
}

func panicRunnerItem(runner connectors.Runner) RunnerItem {
	return RunnerItem{Runner: runner, Config: connectors.RunnerConfig{
		Type: "test", OnError: "continue", Retry: connectors.RunnerRetryConfig{MaxAttempts: 3},
	}}
}

func panicRestartConfig(limit int) *config.RestartConfig {
	return &config.RestartConfig{
		MaxRestarts: &limit, Window: time.Minute, InitialDelay: time.Millisecond, MaxDelay: 4 * time.Millisecond,
	}
}

func receivePanicTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pipeline")
		var zero T
		return zero
	}
}

func TestPanicRecoveryRestartsOnlyAffectedPipeline(t *testing.T) {
	for _, withDestination := range []bool{false, true} {
		name := "nak"
		if withDestination {
			name = "onFailure"
		}
		t.Run(name, func(t *testing.T) {
			poison := testutil.NewAdapter([]byte("poison"), nil)
			healthyEvent := newSignalMessage()
			replacementEvent := newSignalMessage()
			poisonRunner := &closeCountingRunner{process: panickingRunner}
			nextRunner := &closeCountingRunner{}
			dest := &deliveryRunner{}
			healthy := make(chan *message.RunnerMessage, 1)
			var healthyBuilds, affectedBuilds int
			var logOutput bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logOutput, nil))
			cfg := testSupervisorConfig("affected", "healthy")
			cfg.Pipelines[0].Source.Type = "affected"
			cfg.Restart = panicRestartConfig(1)
			s, err := newSupervisor(cfg, logger, func(cfg *config.Config, logger *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
				if cfg.Source.Type != "affected" {
					healthyBuilds++
					return testSupervisorBridge(&channelSource{events: healthy}), nil
				}
				affectedBuilds++
				if affectedBuilds == 2 {
					return testSupervisorBridge(eventSource(message.NewRunnerMessage(replacementEvent))), nil
				}
				b := testSupervisorBridge(eventSource(message.NewRunnerMessage(poison)))
				b.logger = logger
				b.runners = []RunnerItem{panicRunnerItem(poisonRunner), panicRunnerItem(nextRunner)}
				if withDestination {
					b.onFailureRunners = []RunnerItem{panicRunnerItem(dest)}
					b.settlementCapabilitiesKnown = true
				}
				return b, nil
			})
			require.NoError(t, err)
			lifecycle := &lifecycleRecorder{Observer: telemetry.NoopObserver()}
			s.components.observer = lifecycle
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			run := make(chan error, 1)
			go func() { run <- s.Run(ctx) }()
			receivePanicTest(t, replacementEvent.acked)
			healthy <- message.NewRunnerMessage(healthyEvent)
			close(healthy)
			receivePanicTest(t, healthyEvent.acked)
			require.NoError(t, receivePanicTest(t, run))
			require.NoError(t, s.Close())
			require.Equal(t, 2, affectedBuilds)
			require.Equal(t, 1, lifecycle.restarts)
			require.Equal(t, []string{"running", "restarting", "completed"}, lifecycle.states)
			require.Equal(t, 1, healthyBuilds)
			require.EqualValues(t, 1, poisonRunner.calls.Load())
			require.Zero(t, nextRunner.calls.Load())
			require.Contains(t, logOutput.String(), "stack=")
			require.Contains(t, logOutput.String(), "panic_type=string")
			require.NotContains(t, logOutput.String(), panicFixtureValue)
			if withDestination {
				require.Equal(t, 1, poison.AckCalls)
				require.Zero(t, poison.NakCalls)
				fields := dest.lastInput(t).metadata
				require.Equal(t, "permanent", fields["eb.error.class"])
				require.Equal(t, (&PanicError{}).Error(), fields["eb.error.message"])
				require.NotContains(t, fields["eb.error.message"], panicFixtureValue)
			} else {
				require.Equal(t, 1, poison.NakCalls)
				require.Zero(t, poison.AckCalls)
			}
		})
	}
}

type panickingSettlementSource struct {
	*testutil.Adapter
	stage         string
	dataReads     int
	metadataReads int
}

func (s *panickingSettlementSource) GetData() ([]byte, error) {
	s.dataReads++
	if s.stage == "reply data" && s.dataReads > 1 {
		panic(errors.New(panicFixtureValue))
	}
	return s.Adapter.GetData()
}

func (s *panickingSettlementSource) GetMetadata() (map[string]string, error) {
	s.metadataReads++
	// Admission reads source metadata and adds source.type before reply preparation.
	if s.stage == "reply metadata" && s.metadataReads > 2 {
		panic(errors.New(panicFixtureValue))
	}
	return s.Adapter.GetMetadata()
}

func (s *panickingSettlementSource) Ack(reply *message.Reply) error {
	err := s.Adapter.Ack(reply)
	if s.stage == "ack" {
		panic(panicFixtureValue)
	}
	return err
}

func TestPanicRecoverySourceSettlement(t *testing.T) {
	for _, stage := range []string{"reply data", "reply metadata", "ack", "after ack"} {
		t.Run(stage, func(t *testing.T) {
			original := &panickingSettlementSource{Adapter: testutil.NewAdapter(nil, nil), stage: stage}
			event := message.NewRunnerMessage(original)
			if stage == "after ack" {
				event.SetTraceCompletion(func(string, error) { panic(panicFixtureValue) })
			}
			source := &supervisorTestSource{produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
				out := make(chan *message.RunnerMessage, 1)
				out <- event
				go func() {
					<-ctx.Done()
					close(out)
				}()
				return out, nil
			}}
			b := testSupervisorBridge(source)
			b.cfg.Source.Reply = true
			var reports int
			b.onPanic = func(*PanicError) { reports++ }
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var panicErr *PanicError
			require.ErrorAs(t, b.Run(ctx), &panicErr)
			require.NoError(t, b.Close())
			require.Equal(t, 1, reports)
			if stage == "reply data" || stage == "reply metadata" {
				require.Equal(t, 1, original.NakCalls)
				require.Zero(t, original.AckCalls)
				return
			}
			require.Equal(t, 1, original.AckCalls)
			require.Zero(t, original.NakCalls)
		})
	}
}

func TestPanicRecoveryDoesNotRepeatTerminalSettlement(t *testing.T) {
	for _, path := range []string{"filtered", "duplicate"} {
		for _, stage := range []string{"ack", "after ack"} {
			t.Run(path+"/"+stage, func(t *testing.T) {
				ctx := context.Background()
				src := &panickingSettlementSource{Adapter: testutil.NewAdapter(nil, map[string]string{"key": "id"}), stage: stage}
				msg := message.NewRunnerMessage(src)
				if stage == "after ack" {
					msg.SetTraceCompletion(func(string, error) { panic(panicFixtureValue) })
				}
				b := testSupervisorBridge(eventSource())
				dest := &deliveryRunner{}
				b.onFailureRunners = []RunnerItem{panicRunnerItem(dest)}
				var reports int
				b.onPanic = func(*PanicError) { reports++ }
				if path == "filtered" {
					filter, err := expreval.NewExprEvaluator("false")
					require.NoError(t, err)
					_, keep, err := b.processRunnerMessage(ctx, msg, 0, nil, connectors.RunnerConfig{}, nil, filter)
					require.NoError(t, err)
					require.False(t, keep)
				} else {
					store := newDedupStore(time.Minute, 10)
					b.dedup = &deduplication{metadata: "key", store: store}
					key, found, err := b.eventKey(msg)
					require.NoError(t, err)
					require.True(t, found)
					require.Equal(t, claimAccepted, store.claim(key))
					store.confirm(key)
					messages := make(chan *message.RunnerMessage, 1)
					b.admitContextMessage(ctx, messages, msg)
					require.Empty(t, messages)
				}
				require.Equal(t, 1, reports)
				require.Equal(t, 1, src.AckCalls)
				require.Zero(t, src.NakCalls)
				require.Zero(t, dest.calls.Load())
			})
		}
	}
}

type blockedPanicSettlement struct {
	*testutil.Adapter
	started chan struct{}
	release chan struct{}
}

func (s *blockedPanicSettlement) Ack(reply *message.Reply) error {
	close(s.started)
	<-s.release
	return s.Adapter.Ack(reply)
}

func (s *blockedPanicSettlement) Nak() error {
	close(s.started)
	<-s.release
	return s.Adapter.Nak()
}

func TestPanicRecoveryReportsWhileSettlementIsBlocked(t *testing.T) {
	for _, ack := range []bool{false, true} {
		name := "nak"
		if ack {
			name = "ack"
		}
		t.Run(name, func(t *testing.T) {
			src := &blockedPanicSettlement{
				Adapter: testutil.NewAdapter(nil, nil),
				started: make(chan struct{}), release: make(chan struct{}),
			}
			release := sync.OnceFunc(func() { close(src.release) })
			defer release()
			b := testSupervisorBridge(eventSource())
			b.panicSettlementGrace = 20 * time.Millisecond
			if ack {
				b.onFailureRunners = []RunnerItem{panicRunnerItem(&deliveryRunner{})}
				b.settlementCapabilitiesKnown = true
			}
			reports := make(chan *PanicError, 2)
			b.onPanic = func(err *PanicError) { reports <- err }
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.settlePanic(context.Background(), message.NewRunnerMessage(src), 0, "test", message.Permanent(&PanicError{}))
			}()
			receivePanicTest(t, src.started)
			require.NotNil(t, receivePanicTest(t, reports))
			release()
			receivePanicTest(t, done)
			b.reportPanic(&PanicError{})
			require.Empty(t, reports)
			require.Equal(t, 1, src.AckCalls+src.NakCalls)
		})
	}
}

func TestPanicRecoverySupervisorRestartsWhileSettlementIsBlocked(t *testing.T) {
	src := &blockedPanicSettlement{
		Adapter: testutil.NewAdapter(nil, nil),
		started: make(chan struct{}), release: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(src.release) })
	defer release()
	originalClosed := make(chan struct{})
	source := eventSource(message.NewRunnerMessage(src))
	source.close = func() error { close(originalClosed); return nil }
	replacement := newSignalMessage()
	cfg := testSupervisorConfig("affected")
	cfg.Restart = panicRestartConfig(1)
	builds := 0
	s, err := newSupervisor(cfg, newTestLogger(), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		builds++
		if builds > 1 {
			return testSupervisorBridge(eventSource(message.NewRunnerMessage(replacement))), nil
		}
		b := testSupervisorBridge(source)
		b.panicSettlementGrace = 20 * time.Millisecond
		b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
		return b, nil
	})
	require.NoError(t, err)
	s.closeTimeout = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	run := make(chan error, 1)
	go func() { run <- s.Run(ctx) }()
	receivePanicTest(t, src.started)
	receivePanicTest(t, replacement.acked)
	require.NoError(t, receivePanicTest(t, run))
	require.NoError(t, s.Close())
	release()
	receivePanicTest(t, originalClosed)
	require.Equal(t, 1, src.NakCalls)
	require.Zero(t, src.AckCalls)
}

func TestPanicRecoverySupervisorLifecycle(t *testing.T) {
	for _, stage := range []string{"produce", "close", "rebuild"} {
		t.Run(stage, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			cfg := testSupervisorConfig("affected")
			limit := 1
			if stage == "rebuild" {
				limit = 2
			}
			cfg.Restart = panicRestartConfig(limit)
			builds, closes := 0, 0
			s, err := newSupervisor(cfg, logger, func(_ *config.Config, logger *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
				builds++
				if builds > 1 {
					if stage == "rebuild" {
						panic(panicFixtureValue)
					}
					return testSupervisorBridge(eventSource()), nil
				}
				source := eventSource()
				if stage != "close" {
					source.produce = func(context.Context) (<-chan *message.RunnerMessage, error) {
						panic(errors.New(panicFixtureValue))
					}
				}
				source.close = func() error {
					closes++
					if stage == "close" {
						panic(panicFixtureValue)
					}
					return nil
				}
				b := testSupervisorBridge(source)
				b.logger = logger
				return b, nil
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = s.Run(ctx)
			if stage == "rebuild" {
				require.ErrorContains(t, err, "restart limit exceeded")
				require.ErrorContains(t, err, "rebuild failed")
				require.Equal(t, 2, bytes.Count(logs.Bytes(), []byte("failed to rebuild pipeline")))
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, s.Close())
			require.Equal(t, limit+1, builds)
			require.Equal(t, 1, closes)
			require.NotContains(t, logs.String(), panicFixtureValue)
		})
	}
}

func TestPanicRecoverySourceDrainContinues(t *testing.T) {
	b := testSupervisorBridge(eventSource())
	first := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	require.NoError(t, err)
	first.SetWorkspace(w)
	first.SetTraceCompletion(func(string, error) { panic(panicFixtureValue) })
	second := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	var finished string
	second.SetTraceCompletion(func(outcome string, _ error) { finished = outcome })
	source, err := eventSource(first, second).produce(context.Background())
	require.NoError(t, err)
	var reports int
	b.onPanic = func(*PanicError) { reports++ }
	drain := &sourceDrain{done: make(chan struct{})}
	b.startSourceDrain(drain, source)
	receivePanicTest(t, drain.done)
	require.Equal(t, 1, reports)
	require.Equal(t, string(pipelineCancelledDuringDrain), finished)
	require.NoDirExists(t, w.Dir())
}

type panickingDropObserver struct {
	telemetry.Observer
	dropped int
}

func (o *panickingDropObserver) AfterReplyOutcome(outcome string) {
	if outcome == "dropped" {
		o.dropped++
		if o.dropped == 1 {
			panic(panicFixtureValue)
		}
	}
}

func (*panickingDropObserver) AfterReplyQueueDepth(int64) {}

func TestPanicRecoveryAfterReplyDrainContinues(t *testing.T) {
	b := testSupervisorBridge(eventSource())
	b.cfg.AfterReply = &config.AfterReplyConfig{DrainTimeout: time.Millisecond}
	observer := &panickingDropObserver{}
	b.metrics = observer
	b.afterReplyQueue = make(chan *message.RunnerMessage, 2)
	done := make(chan struct{})
	b.afterReplyDone = done
	var once sync.Once
	b.afterReplyCancel = func() { once.Do(func() { close(done) }) }
	defer b.afterReplyCancel()
	var dirs []string
	for range 2 {
		event := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
		w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
		require.NoError(t, err)
		event.SetWorkspace(w)
		dirs = append(dirs, w.Dir())
		b.afterReplyQueue <- event
	}
	var reports int
	b.onPanic = func(*PanicError) { reports++ }
	b.drainAfterReply()
	require.Equal(t, 1, reports)
	require.Equal(t, 2, observer.dropped)
	require.Empty(t, b.afterReplyQueue)
	for _, dir := range dirs {
		require.NoDirExists(t, dir)
	}
}

func TestPanicRecoveryLogsRuntimeErrorMessage(t *testing.T) {
	var logs bytes.Buffer
	b := testSupervisorBridge(eventSource())
	b.logger = slog.New(slog.NewTextHandler(&logs, nil))
	var reports int
	b.onPanic = func(*PanicError) { reports++ }
	func() {
		defer b.recoverAndReportPanic("runtime test")
		var values []int
		_ = values[0]
	}()
	require.Equal(t, 1, reports)
	require.Contains(t, logs.String(), "panic_type=runtime.")
	require.Contains(t, logs.String(), "panic_message=\"runtime error: index out of range")
	require.Contains(t, logs.String(), "stack=")
}

func TestPanicRecoveryRestartLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		fail  bool
	}{
		{name: "disabled"},
		{name: "repeat panic", limit: 1},
		{name: "failed builds", limit: 2, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testSupervisorConfig("affected", "healthy")
			cfg.Pipelines[0].Source.Type = "affected"
			healthyStarted := make(chan struct{})
			healthyCtx := make(chan context.Context, 1)
			healthyEvents := make(chan *message.RunnerMessage)
			cfg.Restart = panicRestartConfig(tc.limit)
			builds := 0
			buildErr := errors.New("builder unavailable")
			s, err := newSupervisor(cfg, newTestLogger(), func(cfg *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
				if cfg.Source.Type != "affected" {
					return testSupervisorBridge(&supervisorTestSource{
						produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
							healthyCtx <- ctx
							close(healthyStarted)
							return healthyEvents, nil
						},
						close: func() error { close(healthyEvents); return nil },
					}), nil
				}
				builds++
				if tc.fail && builds > 1 {
					return nil, buildErr
				}
				event := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
				b := testSupervisorBridge(&supervisorTestSource{produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
					select {
					case <-healthyStarted:
						return eventSource(event).produce(ctx)
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}})
				b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
				return b, nil
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = s.Run(ctx)
			require.ErrorContains(t, err, `pipeline "affected": restart limit exceeded`)
			if tc.fail {
				require.ErrorIs(t, err, buildErr)
			} else {
				require.True(t, message.IsPermanent(err))
			}
			require.ErrorIs(t, receivePanicTest(t, healthyCtx).Err(), context.Canceled)
			require.Equal(t, tc.limit+1, builds)
			require.NoError(t, s.Close())
		})
	}
}

func TestPanicRecoveryAbandonsLockedCloseAndReusesDedup(t *testing.T) {
	var lock sync.Mutex
	lock.Lock()
	var unlock sync.Once
	defer unlock.Do(lock.Unlock)
	closeStarted := make(chan struct{})
	closeFinished := make(chan struct{})
	replacement := newSignalMessage()
	cfg := testSupervisorConfig("affected")
	cfg.Restart = panicRestartConfig(1)
	cfg.Pipelines[0].Deduplication = &config.DeduplicationConfig{Metadata: "key", TTL: time.Minute, MaxKeys: 10}
	pending, confirmed := dedupKey{1}, dedupKey{2}
	var originalStore, replacementStore *dedupStore
	s, err := newSupervisor(cfg, newTestLogger(), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, store *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		if originalStore != nil {
			replacementStore = store
			return testSupervisorBridge(eventSource(message.NewRunnerMessage(replacement))), nil
		}
		originalStore = store
		source := eventSource(message.NewRunnerMessage(testutil.NewAdapter(nil, nil)))
		source.close = func() error {
			close(closeStarted)
			lock.Lock()
			defer lock.Unlock()
			close(closeFinished)
			return nil
		}
		b := testSupervisorBridge(source)
		b.dedup = &deduplication{store: store}
		b.dedup.claim(message.NewRunnerMessage(testutil.NewAdapter(nil, nil)), pending)
		store.claim(confirmed)
		store.confirm(confirmed)
		b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
		return b, nil
	})
	require.NoError(t, err)
	s.closeTimeout = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	run := make(chan error, 1)
	go func() { run <- s.Run(ctx) }()
	receivePanicTest(t, closeStarted)
	receivePanicTest(t, replacement.acked)
	require.NoError(t, receivePanicTest(t, run))
	require.Same(t, originalStore, replacementStore)
	require.Equal(t, claimAccepted, replacementStore.claim(pending))
	require.Equal(t, claimDone, replacementStore.claim(confirmed))
	require.NoError(t, s.Close())
	unlock.Do(lock.Unlock)
	receivePanicTest(t, closeFinished)
}

type restartLogSignal struct {
	started chan struct{}
	once    sync.Once
}

func (s *restartLogSignal) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("restarting pipeline")) {
		s.once.Do(func() { close(s.started) })
	}
	return len(p), nil
}

func TestPanicRecoveryShutdownDuringRestart(t *testing.T) {
	for _, duringBuild := range []bool{false, true} {
		name := "backoff"
		if duringBuild {
			name = "build"
		}
		t.Run(name, func(t *testing.T) {
			restart := &restartLogSignal{started: make(chan struct{})}
			buildStarted := make(chan struct{})
			releaseBuilder := make(chan struct{})
			var release sync.Once
			defer release.Do(func() { close(releaseBuilder) })
			var builds, produces, replacementCloses atomic.Int32
			cfg := testSupervisorConfig("affected")
			cfg.Restart = panicRestartConfig(1)
			if !duringBuild {
				cfg.Restart.InitialDelay = time.Minute
				cfg.Restart.MaxDelay = time.Minute
			}
			s, err := newSupervisor(cfg, slog.New(slog.NewTextHandler(restart, nil)), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
				if builds.Add(1) > 1 {
					close(buildStarted)
					<-releaseBuilder
					return testSupervisorBridge(&supervisorTestSource{
						produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
							produces.Add(1)
							return eventSource().produce(ctx)
						},
						close: func() error { replacementCloses.Add(1); return nil },
					}), nil
				}
				source := eventSource(message.NewRunnerMessage(testutil.NewAdapter(nil, nil)))
				b := testSupervisorBridge(source)
				b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
				return b, nil
			})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			run, shutdown := make(chan error, 1), make(chan error, 1)
			go func() { run <- s.Run(ctx) }()
			receivePanicTest(t, restart.started)
			if duringBuild {
				receivePanicTest(t, buildStarted)
			}
			go func() { shutdown <- s.Close() }()
			require.Eventually(t, func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.closing
			}, time.Second, time.Millisecond)
			cancel()
			release.Do(func() { close(releaseBuilder) })
			require.ErrorIs(t, receivePanicTest(t, run), context.Canceled)
			require.NoError(t, receivePanicTest(t, shutdown))
			require.NoError(t, s.Close())
			require.Zero(t, produces.Load())
			if duringBuild {
				require.EqualValues(t, 1, replacementCloses.Load())
			} else {
				require.EqualValues(t, 1, builds.Load())
			}
		})
	}
}

func TestPanicRecoveryShutdownAbandonsBlockedBuild(t *testing.T) {
	buildStarted := make(chan struct{})
	releaseBuilder := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseBuilder) })
	defer release()
	replacementClosed := make(chan struct{})
	var produces atomic.Int32
	cfg := testSupervisorConfig("affected")
	cfg.Restart = panicRestartConfig(1)
	initial := eventSource()
	initial.produce = func(context.Context) (<-chan *message.RunnerMessage, error) {
		panic(panicFixtureValue)
	}
	builds := 0
	s, err := newSupervisor(cfg, newTestLogger(), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		builds++
		if builds == 1 {
			return testSupervisorBridge(initial), nil
		}
		close(buildStarted)
		<-releaseBuilder
		return testSupervisorBridge(&supervisorTestSource{
			produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
				produces.Add(1)
				return eventSource().produce(ctx)
			},
			close: func() error { close(replacementClosed); return nil },
		}), nil
	})
	require.NoError(t, err)
	s.closeTimeout = 20 * time.Millisecond
	storeClosed := false
	shutdown := s.components.shutdown
	s.components.shutdown = func() error {
		storeClosed = true
		return shutdown()
	}
	run := make(chan error, 1)
	go func() { run <- s.Run(context.Background()) }()
	receivePanicTest(t, buildStarted)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	require.ErrorContains(t, receivePanicTest(t, closed), `pipeline "affected": pipeline build abandoned`)
	require.ErrorIs(t, receivePanicTest(t, run), context.Canceled)
	require.False(t, storeClosed)
	release()
	receivePanicTest(t, replacementClosed)
	require.Zero(t, produces.Load())
}

type panicMetadataSource struct {
	*testutil.Adapter
	panicAt int
	calls   int
}

func (s *panicMetadataSource) GetMetadata() (map[string]string, error) {
	s.calls++
	if s.calls >= s.panicAt {
		panic(panicFixtureValue)
	}
	return s.Adapter.GetMetadata()
}

func TestPanicRecoveryAdmissionAndIfExpr(t *testing.T) {
	for _, stage := range []string{"admission", "ifExpr"} {
		t.Run(stage, func(t *testing.T) {
			src := &panicMetadataSource{Adapter: testutil.NewAdapter(nil, nil), panicAt: 1}
			b := testSupervisorBridge(eventSource(message.NewRunnerMessage(src)))
			if stage == "ifExpr" {
				// Exercise the stage directly so the admission reads do not affect the fixture.
				evaluator, err := expreval.NewExprEvaluator("true")
				require.NoError(t, err)
				_, keep, err := b.processRunnerMessage(context.Background(), message.NewRunnerMessage(src), 0, nil, connectors.RunnerConfig{}, evaluator, nil)
				require.NoError(t, err)
				require.False(t, keep)
			} else {
				dest := &deliveryRunner{}
				b.onFailureRunners = []RunnerItem{panicRunnerItem(dest)}
				require.NoError(t, b.Run(context.Background()))
				require.Zero(t, dest.calls.Load(), "failure record could not read the poisoned metadata")
			}
			require.Equal(t, 1, src.NakCalls)
			require.Zero(t, src.AckCalls)
			require.NoError(t, b.Close())
		})
	}
}

func TestPanicRecoveryAsyncStages(t *testing.T) {
	for _, stage := range []string{"afterReply", "onFailure"} {
		t.Run(stage, func(t *testing.T) {
			src := newSignalMessage()
			runner := &closeCountingRunner{process: panickingRunner}
			b := testSupervisorBridge(eventSource(message.NewRunnerMessage(src)))
			if stage == "afterReply" {
				b.cfg.AfterReply = &config.AfterReplyConfig{Workers: 1, QueueSize: 1, Timeout: time.Second, DrainTimeout: time.Second}
				b.afterReplyRunners = []RunnerItem{panicRunnerItem(runner)}
			} else {
				b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: func(context.Context) error { return errors.New("reject") }})}
				b.runners[0].Config.OnError = ""
				b.onFailureRunners = []RunnerItem{panicRunnerItem(runner)}
			}
			reports := make(chan [2]int, 1)
			b.onPanic = func(*PanicError) {
				reports <- [2]int{src.AckCalls, src.NakCalls}
			}
			require.NoError(t, b.Run(context.Background()))
			require.NoError(t, b.Close())
			require.EqualValues(t, 1, runner.calls.Load())
			if stage == "afterReply" {
				require.Equal(t, [2]int{1, 0}, receivePanicTest(t, reports))
			} else {
				require.Equal(t, [2]int{0, 1}, receivePanicTest(t, reports))
			}
		})
	}
}

func TestPanicRecoveryCoalescesReportsFromOneBridge(t *testing.T) {
	cfg := testSupervisorConfig("affected")
	cfg.Restart = panicRestartConfig(1)
	src := testutil.NewAdapter(nil, nil)
	builds := 0
	s, err := newSupervisor(cfg, newTestLogger(), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		builds++
		if builds > 1 {
			return testSupervisorBridge(eventSource()), nil
		}
		b := testSupervisorBridge(eventSource(message.NewRunnerMessage(src)))
		b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
		b.onFailureRunners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
		return b, nil
	})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Run(ctx))
	require.NoError(t, s.Close())
	require.Equal(t, 2, builds)
	require.Equal(t, 1, src.NakCalls)
}

func TestPanicRecoveryRestartWindowAndBackoff(t *testing.T) {
	now := time.Now()
	r := restartHistory{settings: config.RestartSettings{
		MaxRestarts: 3, Window: time.Minute, InitialDelay: 2 * time.Millisecond, MaxDelay: 5 * time.Millisecond,
	}}
	for _, expected := range []time.Duration{2 * time.Millisecond, 4 * time.Millisecond, 5 * time.Millisecond} {
		delay, allowed := r.next(now)
		require.True(t, allowed)
		require.Equal(t, expected, delay)
		r.attempts = append(r.attempts, now)
	}
	_, allowed := r.next(now.Add(time.Minute - time.Nanosecond))
	require.False(t, allowed)
	delay, allowed := r.next(now.Add(time.Minute))
	require.True(t, allowed)
	require.Equal(t, 2*time.Millisecond, delay)
}

func TestPanicRecoveryReportsLateFailureDestinationPanic(t *testing.T) {
	src := testutil.NewAdapter(nil, nil)
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	b := testSupervisorBridge(eventSource())
	b.cfg.OnFailure = &config.OnFailureConfig{Timeout: 100 * time.Millisecond}
	b.onFailureRunners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: func(context.Context) error {
		close(started)
		<-release
		panic(panicFixtureValue)
	}})}
	reports := make(chan int, 1)
	b.onPanic = func(*PanicError) { reports <- src.NakCalls }
	settled := make(chan struct{})
	go func() {
		defer close(settled)
		b.handleFailedMessage(context.Background(), message.NewRunnerMessage(src), 0, "test", errors.New("reject"), "test failure delivery")
	}()
	receivePanicTest(t, started)
	receivePanicTest(t, settled)
	require.Equal(t, 1, src.NakCalls)
	releaseOnce.Do(func() { close(release) })
	require.Equal(t, 1, receivePanicTest(t, reports))
	require.NoError(t, b.Close())
}

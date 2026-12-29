package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

const defaultSupervisorCloseTimeout = 30 * time.Second

// Supervisor owns the broker, shared observability, and one bridge per resolved pipeline.
type Supervisor struct {
	logger                *slog.Logger
	components            *observabilityComponents
	broker                *broker.Broker
	deregisterBrokerStats func()
	pipelines             []config.ResolvedPipeline
	bridges               []*EventsBridge
	stores                []*dedupStore
	buildBridge           bridgeBuilder
	closeTimeout          time.Duration
	closeOnce             sync.Once
	closeErr              error

	mu        sync.Mutex
	runDone   chan struct{}
	cancelRun context.CancelFunc
	closing   bool
	cleanup   pipelineCleanup
}

type bridgeBuilder func(*config.Config, *slog.Logger, *observabilityComponents, *dedupStore, ...bridgeOption) (*EventsBridge, error)

// NewSupervisor initializes shared observability and all configured pipelines.
func NewSupervisor(cfg *config.Config, logger *slog.Logger) (*Supervisor, error) {
	return newSupervisor(cfg, logger, nil)
}

func newSupervisor(cfg *config.Config, logger *slog.Logger, builder bridgeBuilder) (_ *Supervisor, initErr error) {
	if cfg == nil {
		return nil, fmt.Errorf("config cannot be nil")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger cannot be nil")
	}
	components, err := newObservabilityComponents(cfg, logger)
	if err != nil {
		return nil, err
	}
	s := &Supervisor{
		logger: logger, components: components, pipelines: cfg.ResolvePipelines(),
		closeTimeout: defaultSupervisorCloseTimeout,
	}
	defer func() {
		if initErr != nil {
			initErr = errors.Join(initErr, s.closeCreated(), s.closeBroker(), components.shutdown())
			s.deregisterStats()
		}
	}()
	if cfg.Broker != nil {
		s.broker, err = openSupervisorBroker(cfg.Broker, s.pipelines, logger)
		if err != nil {
			return nil, err
		}
		if observer, ok := components.observer.(telemetry.BrokerStatsObserver); ok {
			s.deregisterBrokerStats = observer.RegisterBrokerStatsReader(func() telemetry.BrokerStats {
				stats := s.broker.Stats()
				queues := make(map[string]telemetry.BrokerQueueStats, len(stats.Queues))
				for name, queue := range stats.Queues {
					queues[name] = telemetry.BrokerQueueStats{Pending: queue.Pending, Delayed: queue.Delayed, Dead: queue.Dead}
				}
				return telemetry.BrokerStats{Queues: queues, Commits: stats.Commits, CommitErrors: stats.CommitErrors, CheckpointFailures: stats.CheckpointFailures}
			})
		}
	}
	if components.server != nil {
		var deadStore dashboard.DeadEventStore
		if s.broker != nil {
			subscriptions, err := internalSubscriptions(s.pipelines)
			if err != nil {
				return nil, err
			}
			deadStore = &brokerDeadEventStore{broker: s.broker, subscriptions: subscriptions, logger: logger}
		}
		components.server.SetDeadEventStore(deadStore, cfg.Dashboard.EventManagement)
	}
	s.buildBridge = builder
	if s.buildBridge == nil {
		s.buildBridge = func(cfg *config.Config, logger *slog.Logger, components *observabilityComponents, store *dedupStore, options ...bridgeOption) (*EventsBridge, error) {
			return newEventsBridge(cfg, logger, components, store, false, options...)
		}
	}
	for _, pipeline := range s.pipelines {
		var store *dedupStore
		if dedupCfg := pipeline.Config.Deduplication; dedupCfg != nil {
			if err := dedupCfg.Normalize(); err != nil {
				return nil, pipelineError(pipeline.Name, fmt.Errorf("deduplication: %w", err))
			}
			store = newDedupStore(dedupCfg.TTL, dedupCfg.MaxKeys)
		}
		bridge, err := s.buildPipeline(pipeline, s.pipelineLogger(pipeline.Name), store)
		if err != nil {
			return nil, pipelineError(pipeline.Name, err)
		}
		scopePipelineTelemetry(bridge, pipeline.Name)
		s.bridges = append(s.bridges, bridge)
		s.stores = append(s.stores, store)
	}
	return s, nil
}

func (s *Supervisor) pipelineLogger(name string) *slog.Logger {
	if name == "" {
		return s.logger
	}
	return s.logger.With("pipeline", name)
}

// Run starts the shared dashboard and runs all pipelines concurrently.
func (s *Supervisor) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.mu.Lock()
	if s.closing || s.runDone != nil {
		s.mu.Unlock()
		return errors.New("supervisor has already run or closed")
	}
	done := make(chan struct{})
	s.runDone, s.cancelRun = done, cancel
	s.mu.Unlock()
	defer close(done)

	var dashboardErrors <-chan error
	if len(s.bridges) > 0 {
		dashboardErrors, _ = s.bridges[0].startDashboard(runCtx, cancel)
	}
	cleanup, runErr := s.runPipelines(runCtx, cancel, dashboardErrors)
	s.cleanup = cleanup
	if runErr != nil {
		return runErr
	}
	return runCtx.Err()
}

type pipelineCleanup struct {
	abandoned bool
	err       error
}

type pipelineResult struct {
	err     error
	cleanup pipelineCleanup
}

func (s *Supervisor) runPipelines(ctx context.Context, cancel context.CancelFunc, dashboardErrors <-chan error) (pipelineCleanup, error) {
	results := make(chan pipelineResult, len(s.bridges))
	for index, current := range s.bridges {
		go func() {
			results <- s.runPipeline(ctx, index, current)
		}()
	}

	var cleanup pipelineCleanup
	var runErr error
	for remaining := len(s.bridges); remaining > 0; {
		select {
		case result := <-results:
			remaining--
			cleanup.abandoned = cleanup.abandoned || result.cleanup.abandoned
			cleanup.err = errors.Join(cleanup.err, result.cleanup.err)
			if result.err != nil && runErr == nil {
				runErr = result.err
				cancel()
			}
		case err := <-dashboardErrors:
			if err != nil && runErr == nil {
				runErr = fmt.Errorf("dashboard server failed: %w", err)
				cancel()
			}
			dashboardErrors = nil
		}
	}
	if runErr == nil {
		select {
		case err := <-dashboardErrors:
			if err != nil {
				runErr = fmt.Errorf("dashboard server failed: %w", err)
			}
		default:
		}
	}
	return cleanup, runErr
}

func (s *Supervisor) runPipeline(ctx context.Context, index int, current *EventsBridge) pipelineResult {
	pipeline := s.pipelines[index]
	logger := s.pipelineLogger(pipeline.Name)
	var sharedObserver telemetry.Observer
	if s.components != nil {
		sharedObserver = s.components.observer
	}
	lifecycle := pipelineLifecycle(sharedObserver)
	lifecycle.PipelineState(pipeline.Name, "running")
	restarts := restartHistory{settings: pipeline.Restart}
	var result pipelineResult
	restarted := false
	for {
		cleanup, cause := s.runGeneration(ctx, current, logger)
		result.cleanup.abandoned = result.cleanup.abandoned || cleanup.abandoned

		// A source that cannot start again after a fault, for example because its server is still
		// down, uses the next attempt of the restart policy.
		retry := isPanicError(cause) || restarted && isSourceStartError(cause)
		if ctx.Err() != nil || !retry {
			state := "completed"
			if cause != nil && ctx.Err() == nil {
				state = "failed"
			}
			lifecycle.PipelineState(pipeline.Name, state)
			result.cleanup.err = pipelineError(pipeline.Name, cleanup.err)
			if cause != nil && !errors.Is(cause, context.Canceled) && ctx.Err() == nil {
				result.err = pipelineError(pipeline.Name, cause)
			}
			return result
		}
		lifecycle.PipelineState(pipeline.Name, "restarting")
		lifecycle.PipelineRestart(pipeline.Name)

		if cleanup.err != nil {
			logger.Error("failed to close faulted pipeline", "error", cleanup.err)
		}
		var rebuild pipelineResult
		current, rebuild = s.rebuildPipeline(ctx, index, logger, &restarts, cause)
		if current == nil {
			lifecycle.PipelineState(pipeline.Name, "failed")
			rebuild.cleanup.abandoned = rebuild.cleanup.abandoned || result.cleanup.abandoned
			return rebuild
		}
		scopePipelineTelemetry(current, pipeline.Name)
		restarted = true
	}
}

// sourceStartError is the failure of a source to start producing events.
type sourceStartError struct{ err error }

func (e *sourceStartError) Error() string {
	return fmt.Sprintf("failed to produce messages from source: %v", e.err)
}

func (e *sourceStartError) Unwrap() error { return e.err }

func isSourceStartError(err error) bool {
	var startErr *sourceStartError
	return errors.As(err, &startErr)
}

func pipelineLifecycle(observer telemetry.Observer) telemetry.PipelineLifecycleObserver {
	if lifecycle, ok := observer.(telemetry.PipelineLifecycleObserver); ok {
		return lifecycle
	}
	return noopPipelineLifecycle{}
}

type noopPipelineLifecycle struct{}

func (noopPipelineLifecycle) PipelineRestart(string)       {}
func (noopPipelineLifecycle) PipelineState(string, string) {}

func scopePipelineTelemetry(bridge *EventsBridge, name string) {
	bridge.pipeline = name
	bridge.metrics, bridge.tracer = telemetry.ForPipelineTelemetry(bridge.metrics, bridge.tracer, name)
}

func (s *Supervisor) runGeneration(ctx context.Context, current *EventsBridge, logger *slog.Logger) (pipelineCleanup, error) {
	generation, cancel := context.WithCancel(ctx)
	defer cancel()
	panics := make(chan *PanicError, 1)
	current.onPanic = func(err *PanicError) {
		select {
		case panics <- err:
		default:
		}
		cancel()
	}

	runResult := make(chan error, 1)
	closed := make(chan error, 1)
	go func() {
		runResult <- current.Run(generation)
		closed <- current.Close()
	}()

	var runErr error
	select {
	case runErr = <-runResult:
	case <-generation.Done():
	}
	cleanup := s.awaitGenerationClose(current, logger, closed)
	select {
	case panicErr := <-panics:
		return cleanup, message.Permanent(panicErr)
	default:
		return cleanup, runErr
	}
}

func (s *Supervisor) awaitGenerationClose(current *EventsBridge, logger *slog.Logger, closed <-chan error) pipelineCleanup {
	timer := time.NewTimer(s.effectiveCloseTimeout())
	defer timer.Stop()
	select {
	case err := <-closed:
		return pipelineCleanup{err: err}
	case <-timer.C:
		current.dedup.releasePending()
		err := fmt.Errorf("pipeline abandoned after %s", s.effectiveCloseTimeout())
		if source, ok := current.source.(*internalSource); ok {
			if closeErr := s.closeWithin(source.Close); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("failed to close internal source: %w", closeErr))
			}
		}
		logger.Error("abandoning pipeline", "error", err)
		return pipelineCleanup{abandoned: true, err: err}
	}
}

// closeWithin bounds a close that can block, for example on a stalled disk.
func (s *Supervisor) closeWithin(closeFunc func() error) error {
	result := make(chan error, 1)
	go func() { result <- closeFunc() }()
	timer := time.NewTimer(s.effectiveCloseTimeout())
	defer timer.Stop()
	select {
	case err := <-result:
		return err
	case <-timer.C:
		return fmt.Errorf("close did not finish within %s", s.effectiveCloseTimeout())
	}
}

func (s *Supervisor) effectiveCloseTimeout() time.Duration {
	if s.closeTimeout > 0 {
		return s.closeTimeout
	}
	return defaultSupervisorCloseTimeout
}

func (s *Supervisor) rebuildPipeline(ctx context.Context, index int, logger *slog.Logger, restarts *restartHistory, cause error) (*EventsBridge, pipelineResult) {
	pipeline := s.pipelines[index]
	for ctx.Err() == nil {
		delay, allowed := restarts.next(time.Now())
		if !allowed {
			err := fmt.Errorf("restart limit exceeded (%d in %s): %w", pipeline.Restart.MaxRestarts, pipeline.Restart.Window, cause)
			return nil, pipelineResult{err: pipelineError(pipeline.Name, err)}
		}
		logger.Warn("restarting pipeline", "delay", delay, "error", cause)
		if !waitForRestart(ctx, delay) {
			break
		}
		restarts.attempts = append(restarts.attempts, time.Now())
		built, abandoned := s.awaitReplacement(ctx, index, logger)
		if abandoned {
			err := fmt.Errorf("pipeline build abandoned after %s", s.effectiveCloseTimeout())
			logger.Error("abandoning pipeline build", "error", err)
			return nil, pipelineResult{cleanup: pipelineCleanup{abandoned: true, err: pipelineError(pipeline.Name, err)}}
		}
		if built.err == nil {
			// The caller owns the replacement even when shutdown began during its build.
			return built.bridge, pipelineResult{}
		}
		cause = fmt.Errorf("rebuild failed: %w", built.err)
		logger.Error("failed to rebuild pipeline", "error", built.err)
	}
	return nil, pipelineResult{}
}

type replacementBuild struct {
	bridge *EventsBridge
	err    error
}

func (s *Supervisor) awaitReplacement(ctx context.Context, index int, logger *slog.Logger) (replacementBuild, bool) {
	result := make(chan replacementBuild)
	abandoned := make(chan struct{})
	go func() {
		bridge, err := s.buildReplacement(index, logger)
		select {
		case result <- replacementBuild{bridge: bridge, err: err}:
		case <-abandoned:
			if bridge != nil {
				if err := bridge.Close(); err != nil {
					logger.Error("failed to close abandoned pipeline replacement", "error", err)
				}
			}
		}
	}()

	select {
	case built := <-result:
		return built, false
	case <-ctx.Done():
	}
	timer := time.NewTimer(s.effectiveCloseTimeout())
	defer timer.Stop()
	select {
	case built := <-result:
		return built, false
	case <-timer.C:
		close(abandoned)
		return replacementBuild{}, true
	}
}

func (s *Supervisor) buildReplacement(index int, logger *slog.Logger) (_ *EventsBridge, err error) {
	defer func() {
		if value := recover(); value != nil {
			logPanic(logger, "rebuild pipeline", value)
			err = message.Permanent(&PanicError{})
		}
	}()
	return s.buildPipeline(s.pipelines[index], logger, s.stores[index])
}

type restartHistory struct {
	settings config.RestartSettings
	attempts []time.Time
}

func (r *restartHistory) next(now time.Time) (time.Duration, bool) {
	cutoff := now.Add(-r.settings.Window)
	for len(r.attempts) > 0 && !r.attempts[0].After(cutoff) {
		r.attempts = r.attempts[1:]
	}
	if len(r.attempts) >= r.settings.MaxRestarts {
		return 0, false
	}
	delay := r.settings.InitialDelay
	for range r.attempts {
		if delay > r.settings.MaxDelay/2 {
			return r.settings.MaxDelay, true
		}
		delay *= 2
	}
	return delay, true
}

func waitForRestart(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

// Close stops the pipelines, then closes the broker and shared observability.
func (s *Supervisor) Close() error {
	s.closeOnce.Do(func() {
		cleanup := s.stopPipelines()
		s.closeErr = errors.Join(cleanup.err, s.closeBroker())
		defer s.deregisterStats()
		if s.components == nil {
			return
		}
		if s.components.server != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := s.components.server.Shutdown(ctx); err != nil {
				s.closeErr = errors.Join(s.closeErr, fmt.Errorf("failed to close dashboard: %w", err))
			}
			cancel()
		}
		shutdown := s.components.shutdown
		if cleanup.abandoned {
			shutdown = s.components.shutdownWithoutStore
		}
		if shutdown != nil {
			s.closeErr = errors.Join(s.closeErr, shutdown())
		}
	})
	return s.closeErr
}

func (s *Supervisor) stopPipelines() pipelineCleanup {
	s.mu.Lock()
	s.closing = true
	done, cancel := s.runDone, s.cancelRun
	s.mu.Unlock()
	if done != nil {
		cancel()
		<-done
		return s.cleanup
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cleanup, err := s.runPipelines(ctx, cancel, nil)
	cleanup.err = errors.Join(cleanup.err, err)
	return cleanup
}

func (s *Supervisor) closeCreated() error {
	var errs []error
	for i := len(s.bridges) - 1; i >= 0; i-- {
		if err := s.bridges[i].Close(); err != nil {
			errs = append(errs, pipelineError(s.pipelines[i].Name, err))
		}
	}
	return errors.Join(errs...)
}

// pipelineError names the failing pipeline; the single-pipeline form has no name.
func pipelineError(name string, err error) error {
	if err == nil || name == "" {
		return err
	}
	return fmt.Errorf("pipeline %q: %w", name, err)
}

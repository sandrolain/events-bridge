package bridge

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"sync"
	"time"

	"github.com/destel/rill"
	"github.com/google/uuid"
	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// RunnerItem holds a runner configuration and its instance
type RunnerItem struct {
	Config          connectors.RunnerConfig
	Runner          connectors.Runner
	IfEvaluator     *expreval.ExprEvaluator
	FilterEvaluator *expreval.ExprEvaluator
}

type pipelineOutcome string
type runnerOutcome string

const (
	defaultRunnerRetryMaxDelay = 5 * time.Second

	// onErrorContinue passes the event to the next runner after a failure.
	onErrorContinue = "continue"

	runnerSkipped                    runnerOutcome   = "skipped"
	runnerSucceeded                  runnerOutcome   = "succeeded"
	runnerFailed                     runnerOutcome   = "failed"
	runnerCancelled                  runnerOutcome   = "cancelled"
	runnerFiltered                   runnerOutcome   = "filtered"
	pipelineFiltered                 pipelineOutcome = "filtered"
	pipelineExpired                  pipelineOutcome = "expired"
	pipelineCompleted                pipelineOutcome = "completed"
	pipelineFailed                   pipelineOutcome = "failed"
	pipelineCancelled                pipelineOutcome = "cancelled"
	pipelineCancelledBeforeAdmission pipelineOutcome = "cancelled_before_admission"
	pipelineCancelledDuringDrain     pipelineOutcome = "cancelled_during_drain"
)

type settlementOperation string

const (
	settlementNone settlementOperation = "none"
	settlementAck  settlementOperation = "ack"
	settlementNak  settlementOperation = "nak"
	unknownValue                       = "unknown"
)

const (
	settlementSucceeded    = "succeeded"
	settlementFailed       = string(pipelineFailed)
	settlementNotAttempted = "not_attempted"
)

// EventsBridge encapsulates the full events bridge lifecycle
type EventsBridge struct {
	pipeline                    string
	scope                       string
	cfg                         *config.Config
	broker                      *broker.Broker
	logger                      *slog.Logger
	source                      connectors.Source
	services                    map[string]connectors.Service
	runners                     []RunnerItem
	afterReplyRunners           []RunnerItem
	onFailureRunners            []RunnerItem
	routeMatcher                *routeMatcher
	firstRouteIndex             int
	settlementCapabilities      connectors.SettlementCapabilities
	settlementCapabilitiesKnown bool
	metrics                     telemetry.Observer
	localMetrics                *telemetry.LocalMetrics
	dashboardStore              *dashboard.Store
	dashboardServer             *dashboard.Server
	sourceSlogCapture           *dashboard.SlogCapture
	dashboardCloseOnce          sync.Once
	dashboardCloseErr           error
	metricsShutdown             func() error
	metricsShutdownOnce         sync.Once
	metricsShutdownErr          error
	tracer                      trace.Tracer
	tracePropagator             propagation.TextMapPropagator
	traceUnsupportedSources     sync.Map
	traceShutdownTimeout        time.Duration
	dashboardExecutions         sync.Map
	sourceDrain                 *sourceDrain
	pipelineStarted             sync.Map
	afterReplyQueue             chan *message.RunnerMessage
	afterReplyCancel            context.CancelFunc
	afterReplyDone              chan struct{}
	afterReplyOnce              sync.Once
	afterReplyDrainOnce         sync.Once
	afterReplyMu                sync.Mutex
	afterReplyClosed            bool
	failureGate                 chan struct{}
	failureGateOnce             sync.Once
	failureStateMu              sync.Mutex
	failureAbandoned            chan struct{}
	failureIsAbandoned          bool
	failureClosing              bool
	failureActiveDone           chan struct{}
	dedup                       *deduplication
	sharedObservability         bool
	onPanic                     func(*PanicError)
	panicReportOnce             sync.Once
	panicSettlementGrace        time.Duration
}

type sourceDrain struct {
	done chan struct{}
	once sync.Once
}

func (d *sourceDrain) finish() {
	if d != nil {
		d.once.Do(func() { close(d.done) })
	}
}

// HandleSuccess acknowledges a message successfully and logs at info level
func (b *EventsBridge) HandleSuccess(msg *message.RunnerMessage, operation string, logArgs ...any) {
	b.handleSuccessOutcome(msg, pipelineCompleted, false, operation, logArgs...)
}

func (b *EventsBridge) handleSuccessOutcome(msg *message.RunnerMessage, outcome pipelineOutcome, reply bool, operation string, logArgs ...any) {
	b.logger.Info(operation, logArgs...)
	if msg == nil {
		b.logger.Warn("cannot ack nil message in " + operation)
		return
	}
	defer b.recoverSettlementPanic(msg, "ack event")
	b.dedup.settle(msg, true) // before the source can deliver the event again
	ackErr := msg.GetOriginal().Ack(nil)
	cleanupErr := msg.CloseWorkspace()
	b.logWorkspaceCloseError(cleanupErr, "failed to close message workspace after ack")
	result := settlementSucceeded
	if ackErr != nil {
		result = settlementFailed
		b.logger.Error("failed to ack message after "+operation, "error", ackErr)
	}
	b.recordSettlementOutcome(msg, outcome, settlementAck, reply, result, ackErr, nil, cleanupErr)
}

// HandleError handles error cases with consistent logging and nak behavior
func (b *EventsBridge) HandleError(msg *message.RunnerMessage, err error, operation string, additionalFields ...any) {
	b.handleErrorOutcome(msg, err, pipelineFailed, operation, additionalFields...)
}

func (b *EventsBridge) handleErrorOutcome(msg *message.RunnerMessage, err error, outcome pipelineOutcome, operation string, additionalFields ...any) {
	logArgs := append([]any{"error", err}, additionalFields...)
	b.logger.Error(operation, logArgs...)
	if msg == nil {
		b.logger.Warn("cannot nak nil message in " + operation)
		return
	}
	defer b.recoverSettlementPanic(msg, "nak event")
	b.dedup.settle(msg, false)
	nakErr := msg.GetOriginal().Nak()
	cleanupErr := msg.CloseWorkspace()
	b.logWorkspaceCloseError(cleanupErr, "failed to close message workspace after nak")
	result := settlementSucceeded
	if nakErr != nil {
		result = settlementFailed
		b.logger.Error("failed to nak message after "+operation, "error", nakErr)
	}
	b.recordSettlementOutcome(msg, outcome, settlementNak, false, result, nakErr, nil, cleanupErr)
}

// HandleRunnerError is a rill-compatible version of HandleError that returns the message for pipeline processing
func (b *EventsBridge) HandleRunnerError(msg *message.RunnerMessage, err error, operation string, additionalFields ...any) (*message.RunnerMessage, bool, error) {
	b.handleErrorOutcome(msg, err, pipelineFailed, operation, additionalFields...)
	return nil, false, nil
}

func (b *EventsBridge) settlementCapability(operation settlementOperation) string {
	if operation == settlementNone {
		return "not_applicable"
	}
	if !b.settlementCapabilitiesKnown {
		return unknownValue
	}
	supported := false
	switch operation {
	case settlementAck:
		supported = b.settlementCapabilities.Ack
	case settlementNak:
		supported = b.settlementCapabilities.Nak
	}
	if supported {
		return "supported"
	}
	return "unsupported"
}

func (b *EventsBridge) observer() telemetry.Observer {
	if b.metrics != nil {
		return b.metrics
	}
	return telemetry.NoopObserver()
}

func (b *EventsBridge) metricsEnabled() bool { return b.observer().Enabled() }

func (b *EventsBridge) metricsSettlement(operation settlementOperation, capability, result string) {
	sourceType := unknownValue
	if b.cfg != nil {
		sourceType = b.cfg.Source.Type
	}
	b.observer().Settlement(sourceType, string(operation), capability, result)
}

func (b *EventsBridge) recordSettlementOutcome(msg *message.RunnerMessage, outcome pipelineOutcome, operation settlementOperation, reply bool, result string, settlementErr, replyPreparationErr, workspaceCleanupErr error) {
	b.recordSettlementOutcomeWithDashboard(msg, outcome, operation, reply, result, settlementErr, replyPreparationErr, workspaceCleanupErr, true)
}

func (b *EventsBridge) recordSettlementOutcomeWithoutDashboardFinish(msg *message.RunnerMessage, outcome pipelineOutcome, operation settlementOperation, reply bool, result string, settlementErr, replyPreparationErr, workspaceCleanupErr error) {
	b.recordSettlementOutcomeWithDashboard(msg, outcome, operation, reply, result, settlementErr, replyPreparationErr, workspaceCleanupErr, false)
}

func (b *EventsBridge) recordSettlementOutcomeWithDashboard(msg *message.RunnerMessage, outcome pipelineOutcome, operation settlementOperation, reply bool, result string, settlementErr, replyPreparationErr, workspaceCleanupErr error, finishDashboard bool) {
	fields := []any{
		"pipeline_outcome", outcome,
		"settlement_operation", operation,
		"settlement_capability", b.settlementCapability(operation),
		"settlement_result", result,
		"reply_requested", reply,
	}
	if b.cfg != nil {
		fields = append(fields, "source_type", b.cfg.Source.Type)
		if reply {
			replyCapability := unknownValue
			if b.settlementCapabilitiesKnown {
				replyCapability = "unsupported"
				if b.settlementCapabilities.Reply {
					replyCapability = "supported"
				}
			}
			fields = append(fields, "reply_capability", replyCapability)
		}
	}
	if settlementErr != nil {
		fields = append(fields, "settlement_error", settlementErr)
	}
	if replyPreparationErr != nil {
		fields = append(fields, "reply_preparation_error", replyPreparationErr)
	}
	if workspaceCleanupErr != nil {
		fields = append(fields, "workspace_cleanup_error", workspaceCleanupErr)
	}
	b.logger.Debug("pipeline settlement outcome", fields...)
	b.metricsSettlement(operation, b.settlementCapability(operation), result)
	// A failed ACK still keeps the key: the effects already happened.
	b.dedup.settle(msg, operation == settlementAck && replyPreparationErr == nil)
	if finishDashboard {
		b.finishDashboardExecution(msg, string(outcome))
	}
	b.finishPipelineTrace(msg, string(outcome), settlementErr)
	if b.metricsEnabled() {
		if started, ok := b.pipelineStarted.LoadAndDelete(msg); ok {
			if startedAt, isTime := started.(time.Time); isTime {
				b.observer().PipelineDuration(string(outcome), time.Since(startedAt))
			}
		}
	}
}

func (b *EventsBridge) finishPipelineTrace(msg *message.RunnerMessage, outcome string, err error) {
	if msg == nil {
		return
	}
	msg.FinishTrace(outcome, err)
}

func (b *EventsBridge) recordRunnerOutcome(index int, runnerType string, outcome runnerOutcome) {
	b.logger.Debug("runner outcome", "runner_type", runnerType, "runner_outcome", outcome)
	b.observer().RunnerOutcome(index, runnerType, string(outcome))
}

func (b *EventsBridge) handleRunnerErrorOutcome(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, runnerType string, err error, operation string, additionalFields ...any) (*message.RunnerMessage, bool, error) {
	outcome := runnerFailed
	pipelineResult := pipelineFailed
	if ctx.Err() != nil {
		outcome = runnerCancelled
		pipelineResult = pipelineCancelled
	}
	b.recordRunnerOutcome(runnerIndex, runnerType, outcome)
	if b.failureDestinationEligible(ctx, msg) {
		b.handleFailedMessage(ctx, msg, runnerIndex, runnerType, err, operation, additionalFields...)
		return nil, false, nil
	}
	b.handleErrorOutcome(msg, err, pipelineResult, operation, additionalFields...)
	return nil, false, nil
}

func (b *EventsBridge) callRunner(ctx context.Context, msg *message.RunnerMessage, index int, runnerType string, runner connectors.Runner) error {
	ctx = msg.TraceContext(ctx)
	var span trace.Span
	if b.tracer != nil {
		ctx, span = b.tracer.Start(ctx, "runner.attempt",
			trace.WithAttributes(attribute.String("runner.type", runnerType), attribute.Int("runner.index", index)),
		)
	}
	observer := b.observer()
	if boundary, ok := observer.(telemetry.BoundaryObserver); ok {
		ctx = telemetry.WithBoundaryObserver(ctx, boundary)
	}
	ctx, capture, slogCapture, execution, dashboardStarted, attemptNo := b.prepareDashboardCapture(ctx, msg, index, runnerType, observer)
	started := time.Now()
	if observer.Enabled() {
		observer.RunnerInFlight(index, runnerType, 1)
		defer observer.RunnerInFlight(index, runnerType, -1)
	}
	if slogCapture != nil {
		connectors.LoggerFromContext(ctx).Info("runner job started")
	}
	err := b.processRunnerAttempt(ctx, msg, runner)
	if span != nil {
		if err != nil {
			span.SetStatus(codes.Error, "runner attempt failed")
		}
		span.End()
	}
	if slogCapture != nil {
		logger := connectors.LoggerFromContext(ctx)
		if err != nil {
			logger.Error("runner job failed", "error", err)
		} else {
			logger.Info("runner job completed")
		}
	}
	if slogCapture != nil {
		slogCapture.Close()
	}
	if observer.Enabled() {
		observer.RunnerCall(index, runnerType, time.Since(started))
	}
	b.finishDashboardAttempt(capture, execution, index, runnerType, attemptNo, dashboardStarted, err)
	return err
}

func runnerRetryDelay(cfg connectors.RunnerRetryConfig, retry int) time.Duration {
	delay := cfg.InitialDelay
	if delay <= 0 {
		delay = 100 * time.Millisecond
	}
	maxDelay := effectiveRunnerRetryMaxDelay(cfg)
	for i := 1; i < retry && delay < maxDelay; i++ {
		if delay > maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}
	if delay <= 1 {
		return delay
	}
	jitter, err := cryptorand.Int(cryptorand.Reader, big.NewInt(int64(delay)+1))
	if err != nil {
		return delay
	}
	return time.Duration(jitter.Int64())
}

func (b *EventsBridge) callRunnerWithRetry(ctx context.Context, msg *message.RunnerMessage, index int, runnerType string, runner connectors.Runner, cfg connectors.RunnerRetryConfig) error {
	attempts := cfg.MaxAttempts // zero means no limit, which only MaxElapsed allows
	if attempts <= 0 && cfg.MaxElapsed <= 0 {
		attempts = 1
	}
	started := time.Now()
	var err error
	for attempt := 1; attempts == 0 || attempt <= attempts; attempt++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = b.callRunner(ctx, msg, index, runnerType, runner)
		if err == nil || (attempts > 0 && attempt == attempts) || message.IsPermanent(err) {
			return err
		}
		delay, ok := nextRetryDelay(cfg, attempt, started, err)
		if !ok {
			return err
		}
		if deadline, ok := msg.GetRequestDeadline(); ok && !deadline.After(time.Now().Add(delay)) {
			// No time for another call. Fail at the deadline and not before, so that the source still
			// reports a timeout to its caller.
			if waitErr := b.waitForRetry(ctx, index, runnerType, time.Until(deadline)); waitErr != nil {
				return waitErr
			}
			return err
		}
		if expires, ok := messageExpiry(msg); ok && !expires.After(time.Now().Add(delay)) {
			return err // the event expires before the next call
		}
		fields := []any{"runner_type", runnerType, "attempt", attempt}
		if attempts > 0 {
			fields = append(fields, "max_attempts", attempts)
		}
		fields = append(fields, "retry_delay", delay, "error", err)
		if cfg.MaxElapsed > 0 {
			fields = append(fields, "elapsed", time.Since(started), "max_elapsed", cfg.MaxElapsed)
		}
		b.logger.Warn("runner processing failed; retrying", fields...)
		if waitErr := b.waitForRetry(ctx, index, runnerType, delay); waitErr != nil {
			return waitErr
		}
	}
	return err
}

// nextRetryDelay returns the wait after a failed attempt, or false if MaxElapsed has passed.
func nextRetryDelay(cfg connectors.RunnerRetryConfig, attempt int, started time.Time, err error) (time.Duration, bool) {
	delay := runnerRetryDelay(cfg, attempt)
	if retryAfter, ok := message.RetryAfterDelay(err); ok {
		delay = min(max(delay, retryAfter), effectiveRunnerRetryMaxDelay(cfg))
	}
	if cfg.MaxElapsed <= 0 {
		return delay, true
	}
	remaining := cfg.MaxElapsed - time.Since(started)
	return min(delay, remaining), remaining > 0
}

// waitForRetry waits for delay and counts the event as waiting in the meantime.
func (b *EventsBridge) waitForRetry(ctx context.Context, index int, runnerType string, delay time.Duration) error {
	if observer, ok := b.observer().(telemetry.RunnerWaitObserver); ok {
		observer.RunnerWaiting(index, runnerType, 1)
		defer observer.RunnerWaiting(index, runnerType, -1)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// holdsEvents reports whether a runner can keep an event for long while its destination is down.
func holdsEvents(runners []connectors.RunnerConfig) bool {
	return slices.ContainsFunc(runners, func(cfg connectors.RunnerConfig) bool { return cfg.Retry.MaxElapsed > 0 })
}

func effectiveRunnerRetryMaxDelay(cfg connectors.RunnerRetryConfig) time.Duration {
	if cfg.MaxDelay > 0 {
		return cfg.MaxDelay
	}
	return defaultRunnerRetryMaxDelay
}

func (b *EventsBridge) handleConfiguredRunnerFailure(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, cfg connectors.RunnerConfig, err error) (*message.RunnerMessage, bool, error) {
	if isPanicError(err) {
		b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFailed)
		b.settlePanic(ctx, msg, runnerIndex, cfg.Type, err)
		return nil, false, nil
	}
	if cfg.OnError == onErrorContinue && ctx.Err() == nil && !isPanicError(err) {
		b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFailed)
		b.logger.Error("runner failed; continuing to next runner", "runner_type", cfg.Type, "error", err)
		return msg, true, nil
	}
	return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
}

func (b *EventsBridge) recordUnsettledOutcome(msg *message.RunnerMessage, outcome pipelineOutcome) {
	if msg != nil {
		defer func() {
			b.logWorkspaceCloseError(msg.CloseWorkspace(), "failed to close cancelled message workspace", "pipeline_outcome", outcome)
		}()
		defer b.pipelineStarted.Delete(msg)
	}
	fields := []any{
		"pipeline_outcome", outcome,
		"settlement_operation", settlementNone,
		"settlement_capability", b.settlementCapability(settlementNone),
		"settlement_result", settlementNotAttempted,
		"reply_requested", false,
	}
	if b.cfg != nil {
		fields = append(fields, "source_type", b.cfg.Source.Type)
	}
	b.logger.Debug("pipeline settlement outcome", fields...)
	b.metricsSettlement(settlementNone, b.settlementCapability(settlementNone), settlementNotAttempted)
	b.dedup.settle(msg, false)
	b.finishDashboardExecution(msg, string(outcome))
	b.finishPipelineTrace(msg, string(outcome), nil)
}

// NewEventsBridge creates a new EventsBridge instance and initializes all connectors
func NewEventsBridge(cfg *config.Config, logger *slog.Logger) (*EventsBridge, error) {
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

	return newEventsBridge(cfg, logger, components, nil, true)
}

type bridgeOption func(*EventsBridge)

func withBroker(value *broker.Broker) bridgeOption {
	return func(b *EventsBridge) { b.broker = value }
}

func newEventsBridge(cfg *config.Config, logger *slog.Logger, components *observabilityComponents, store *dedupStore, ownsObservability bool, options ...bridgeOption) (initialized *EventsBridge, initErr error) {
	bridge := &EventsBridge{
		scope:                uuid.NewString(),
		cfg:                  cfg,
		logger:               logger,
		runners:              make([]RunnerItem, len(cfg.Runners)),
		metrics:              components.observer,
		tracer:               components.tracer,
		tracePropagator:      components.propagator,
		traceShutdownTimeout: components.traceShutdownTimeout,
		localMetrics:         components.localMetrics,
		dashboardStore:       components.store,
		dashboardServer:      components.server,
		metricsShutdown:      components.shutdown,
		sharedObservability:  !ownsObservability,
		services:             make(map[string]connectors.Service),
	}
	for _, option := range options {
		option(bridge)
	}
	if store != nil {
		bridge.dedup = &deduplication{store: store}
	}
	defer func() {
		if initialized == nil {
			if err := bridge.Close(); err != nil {
				logger.Error("failed to close bridge after startup error", "error", err)
			}
		}
	}()
	if err := checkHold(cfg); err != nil {
		return nil, err
	}
	if err := bridge.initializeServices(); err != nil {
		return nil, fmt.Errorf("services init: %w", err)
	}
	if err := bridge.initializeRunnerExpressions(); err != nil {
		return nil, fmt.Errorf("runner expressions init: %w", err)
	}
	if err := bridge.initializeSource(); err != nil {
		return nil, fmt.Errorf("source init: %w", err)
	}
	if err := bridge.checkHoldSupport(); err != nil {
		return nil, err
	}
	if err := bridge.checkAfterReplySupport(); err != nil {
		return nil, err
	}
	if err := bridge.initializeRunners(); err != nil {
		return nil, fmt.Errorf("runners init: %w", err)
	}
	if err := bridge.initializeAfterReply(); err != nil {
		return nil, err
	}
	if err := bridge.initializeOnFailure(); err != nil {
		return nil, err
	}
	bridge.logUnsupportedTraceRunners()

	return bridge, nil
}

func (b *EventsBridge) logUnsupportedTraceRunners() {
	if b.tracer == nil {
		return
	}
	runners := append(append(append([]RunnerItem{}, b.runners...), b.afterReplyRunners...), b.onFailureRunners...)
	for index, item := range runners {
		if !connectors.RunnerCapabilitiesOf(item.Runner).TracePropagation {
			b.logger.Warn("runner does not support W3C trace propagation", "runner_type", item.Config.Type, "runner_index", index)
		}
	}
}

type observabilityComponents struct {
	observer             telemetry.Observer
	localMetrics         *telemetry.LocalMetrics
	store                *dashboard.Store
	server               *dashboard.Server
	tracer               trace.Tracer
	propagator           propagation.TextMapPropagator
	traceShutdownTimeout time.Duration
	shutdown             func() error
	shutdownWithoutStore func() error
}

func newObservabilityComponents(cfg *config.Config, logger *slog.Logger) (*observabilityComponents, error) {
	metricsObserver, shutdownOTLP, err := telemetry.NewMetrics(cfg.Telemetry.Metrics, logger)
	if err != nil {
		return nil, fmt.Errorf("metrics init: %w", err)
	}
	components := &observabilityComponents{}
	traces, err := telemetry.NewTraces(cfg.Telemetry.Traces, logger)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("traces init: %w", err), shutdownOTLP())
	}
	if traces != nil {
		components.tracer = traces.Tracer
		components.propagator = traces.Propagator
		components.traceShutdownTimeout = traces.ShutdownTimeout
	}
	shutdownTraces := func() error {
		if traces == nil || traces.Shutdown == nil {
			return nil
		}
		return traces.Shutdown()
	}
	if err := initDashboardComponents(cfg.Dashboard, components, shutdownOTLP, shutdownTraces); err != nil {
		return nil, err
	}
	components.observer = telemetry.NewCompositeObserver(metricsObserver, components.localMetrics)
	shutdownComponents := func(closeStore bool) error {
		var shutdownErrors []error
		if err := shutdownTraces(); err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
		if shutdownOTLP != nil {
			if err := shutdownOTLP(); err != nil {
				shutdownErrors = append(shutdownErrors, err)
			}
		}
		if components.localMetrics != nil {
			if err := components.localMetrics.Shutdown(); err != nil {
				shutdownErrors = append(shutdownErrors, err)
			}
		}
		if closeStore && components.store != nil {
			if err := components.store.Close(); err != nil {
				shutdownErrors = append(shutdownErrors, err)
			}
		}
		return errors.Join(shutdownErrors...)
	}
	components.shutdown = func() error { return shutdownComponents(true) }
	components.shutdownWithoutStore = func() error { return shutdownComponents(false) }
	return components, nil
}

func (b *EventsBridge) initializeRunnerExpressions() error {
	routeMatcher, firstRouteIndex, err := newRouteMatcher(b.cfg.Runners)
	if err != nil {
		return fmt.Errorf("runner routes: %w", err)
	}
	b.routeMatcher = routeMatcher
	b.firstRouteIndex = firstRouteIndex

	for i, cfg := range b.cfg.Runners {
		item, err := newRunnerItem(i, cfg)
		if err != nil {
			return err
		}
		b.runners[i] = item
	}
	return nil
}

func (b *EventsBridge) initializeServices() error {
	for _, cfg := range b.cfg.Services {
		if _, exists := b.services[cfg.Name]; exists {
			return fmt.Errorf("duplicate service name %q", cfg.Name)
		}
		service, err := loadServicePlugin(b.scope, cfg.Type, connectors.NewServiceMethodName, connectors.NewServiceConfigName, cfg.Options)
		if err != nil {
			return fmt.Errorf("create service %q: %w", cfg.Name, err)
		}
		b.services[cfg.Name] = service
	}
	return nil
}

var loadServicePlugin = func(scope, connectorType, methodName, configMethodName string, options map[string]any) (connectors.Service, error) {
	return loadConnectorPlugin[connectors.Service](scope, connectorType, methodName, configMethodName, options)
}

var loadRunnerPlugin = func(scope, connectorType, methodName, configMethodName string, options map[string]any) (connectors.Runner, error) {
	return loadConnectorPlugin[connectors.Runner](scope, connectorType, methodName, configMethodName, options)
}

// initializeSource creates and configures the source connector
func (b *EventsBridge) initializeSource() error {
	b.logger.Info("creating source", "type", b.cfg.Source.Type, "buffer", b.cfg.Source.Buffer)

	var source connectors.Source
	var err error
	if b.cfg.Source.Type == internalSourceType {
		source, err = b.newInternalSource()
	} else {
		if err := checkSourceReply(b.cfg.Source); err != nil {
			return err
		}
		source, err = loadConnectorPlugin[connectors.Source](
			b.scope,
			b.cfg.Source.Type,
			connectors.NewSourceMethodName,
			connectors.NewSourceConfigName,
			b.cfg.Source.Options,
		)
	}
	if err != nil {
		return fmt.Errorf("failed to create source: %w", err)
	}

	b.source = source
	b.logSourceSettlementCapabilities()
	return b.initializeDeduplication()
}

func (b *EventsBridge) logSourceSettlementCapabilities() {
	provider, ok := b.source.(connectors.SettlementCapabilitiesProvider)
	if !ok {
		b.settlementCapabilitiesKnown = false
		b.logger.Warn("source settlement capabilities are unknown", "type", b.cfg.Source.Type)
		return
	}

	capabilities := provider.SettlementCapabilities()
	b.settlementCapabilities = capabilities
	b.settlementCapabilitiesKnown = true
	b.logger.Info("source settlement capabilities",
		"type", b.cfg.Source.Type,
		"ack", capabilities.Ack,
		"nak", capabilities.Nak,
		"reply", capabilities.Reply,
	)

	unsupported := make([]string, 0, 3)
	if !capabilities.Ack {
		unsupported = append(unsupported, "ACK")
	}
	if !capabilities.Nak {
		unsupported = append(unsupported, "NAK")
	}
	if b.cfg.Source.Reply && !capabilities.Reply {
		unsupported = append(unsupported, "reply")
	}
	if len(unsupported) > 0 {
		b.logger.Warn("source has unsupported settlement operations",
			"type", b.cfg.Source.Type,
			"operations", unsupported,
		)
	}
}

// initializeRunners creates and configures all runner connectors
func (b *EventsBridge) initializeRunners() error {
	if len(b.cfg.Runners) == 0 {
		b.logger.Info("no runner configured, messages will be passed through without processing")
		return nil
	}

	b.logger.Info("creating runners", "count", len(b.cfg.Runners))

	for i, runnerConfig := range b.cfg.Runners {
		b.logger.Info("creating runner", "type", runnerConfig.Type)

		runner, err := b.loadRunner(i, runnerConfig, "runners", i)
		if err != nil {
			return err
		}
		b.runners[i].Runner = runner
	}

	return nil
}

// loadRunner creates the runner at the given pipeline index and grants its services.
// The "pass" type has no runner instance.
func (b *EventsBridge) loadRunner(index int, cfg connectors.RunnerConfig, stage string, stageIndex int) (connectors.Runner, error) {
	if cfg.Type == passRunnerType {
		return nil, nil
	}
	if cfg.Type == emitRunnerType {
		if b.broker == nil {
			return nil, fmt.Errorf("failed to create runner %d: emit runner requires a broker", index)
		}
		options, err := config.ParseEmitOptions(cfg.Options)
		if err != nil {
			return nil, fmt.Errorf("failed to create emit runner %d: %w", index, err)
		}
		return &emitRunner{bridge: b, options: options, stage: stage, index: stageIndex, captureLogs: cfg.CaptureLogs}, nil
	}
	runner, err := loadRunnerPlugin(b.scope, cfg.Type, connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, cfg.Options)
	if err != nil {
		return nil, fmt.Errorf("failed to create runner %d: %w", index, err)
	}
	if err := b.configureRunnerServices(index, runner, cfg); err != nil {
		if closeErr := closeWithRetry(runner.Close, 3, time.Second); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("failed to close runner %d: %w", index, closeErr))
		}
		return nil, err
	}
	return runner, nil
}

func newRunnerItem(index int, cfg connectors.RunnerConfig) (RunnerItem, error) {
	ifEvaluator, err := expreval.NewExprEvaluator(cfg.IfExpr)
	if err != nil {
		return RunnerItem{}, fmt.Errorf("runner %d ifExpr: %w", index, err)
	}
	filterEvaluator, err := expreval.NewExprEvaluator(cfg.FilterExpr)
	if err != nil {
		return RunnerItem{}, fmt.Errorf("runner %d filterExpr: %w", index, err)
	}
	return RunnerItem{Config: cfg, IfEvaluator: ifEvaluator, FilterEvaluator: filterEvaluator}, nil
}

func (b *EventsBridge) configureRunnerServices(index int, runner connectors.Runner, cfg connectors.RunnerConfig) error {
	if len(cfg.Services) == 0 {
		return nil
	}
	if !connectors.RunnerCapabilitiesOf(runner).Services {
		return fmt.Errorf("runner %d (%s) does not support service access", index, cfg.Type)
	}
	consumer, ok := runner.(connectors.ServiceConsumer)
	if !ok {
		return fmt.Errorf("runner %d (%s) does not support service access", index, cfg.Type)
	}
	bindings := make(map[string]connectors.ServiceBinding, len(cfg.Services))
	for alias, grant := range cfg.Services {
		service, exists := b.services[grant.Ref]
		if !exists {
			return fmt.Errorf("runner %d service %q references unknown service %q", index, alias, grant.Ref)
		}
		reader, supportsLookup := service.(connectors.KeyValueReader)
		writer, supportsWrite := service.(connectors.KeyValueWriter)
		query, supportsQuery := service.(connectors.QueryExecutor)
		exec, supportsExec := service.(connectors.CommandExecutor)
		operations := make(map[string]bool, len(grant.Operations))
		for _, operation := range grant.Operations {
			if !serviceOperationSupported(service, operation) {
				return fmt.Errorf("runner %d service %q does not support operation %q", index, alias, operation)
			}
			operations[operation] = true
		}
		binding := connectors.ServiceBinding{Operations: operations}
		if supportsLookup && operations["get"] {
			binding.KeyValue = reader
		}
		if supportsWrite && (operations["set"] || operations["delete"]) {
			binding.KeyValueWriter = writer
		}
		if supportsQuery && operations["query"] {
			binding.Query = query
		}
		if supportsExec && operations["exec"] {
			binding.Exec = exec
		}
		bindings[alias] = binding
	}
	if err := consumer.ConfigureServices(bindings); err != nil {
		return fmt.Errorf("configure services for runner %d: %w", index, err)
	}
	return nil
}

func serviceOperationSupported(service connectors.Service, operation string) bool {
	supported := false
	switch operation {
	case "get":
		_, supported = service.(connectors.KeyValueReader)
	case "set", "delete":
		_, supported = service.(connectors.KeyValueWriter)
	case "query":
		_, supported = service.(connectors.QueryExecutor)
	case "exec":
		_, supported = service.(connectors.CommandExecutor)
	}
	if !supported {
		return false
	}
	supporter, ok := service.(connectors.OperationSupporter)
	return !ok || supporter.SupportsOperation(operation)
}

// Run starts the event bridge and processes messages until context is cancelled
func (b *EventsBridge) Run(ctx context.Context) (runErr error) {
	defer b.recoverOperationPanic("run pipeline", &runErr)
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	finishFaultHandling := b.startFaultHandling(ctx, runCancel)
	defer func() {
		if faultErr := finishFaultHandling(); faultErr != nil && b.onPanic == nil {
			runErr = faultErr
		}
	}()
	if len(b.afterReplyRunners) > 0 {
		b.startAfterReplyWorkers(ctx)
	}
	defer b.drainAfterReply()
	var dashboardListenErr <-chan error
	if !b.sharedObservability {
		var stopDashboard func()
		dashboardListenErr, stopDashboard = b.startDashboard(ctx, runCancel)
		defer stopDashboard()
	}

	// Start message production from source
	sourceComponentID := pipelineComponentID(b.pipelineName(), sourceLogComponentID(b.cfg.Source.Type))
	sourceLogger := b.logger.With("component_id", sourceComponentID, "component_type", "source")
	sourceCtx := connectors.WithLogger(ctx, sourceLogger)
	if b.dashboardStore != nil && b.cfg.Source.CaptureLogs {
		b.sourceSlogCapture = dashboard.NewSlogCapture(b.dashboardStore, sourceComponentID, "source", b.logger, b.pipelineName())
		sourceCtx = connectors.WithLogger(ctx, b.sourceSlogCapture.Logger())
	}
	sourceCtx = telemetry.WithRequestMetricsObserver(sourceCtx, b.observer())
	if holder, ok := b.source.(connectors.EventHolder); ok && holdsEvents(b.cfg.Runners) {
		holder.HoldEvents()
	}
	c, err := b.source.Produce(sourceCtx, b.cfg.Source.Buffer)
	if err != nil {
		return &sourceStartError{err: err}
	}
	b.sourceDrain = &sourceDrain{done: make(chan struct{})}

	out := rill.FromChan(b.contextMessages(ctx, c), nil)
	defer func() {
		runCancel()
		rill.Drain(out)
	}()

	// Apply runner pipeline if configured
	if len(b.runners) > 0 {
		b.logger.Info("runner starting to consume messages from source")
		out = b.applyRunners(ctx, out)
	} else {
		b.logger.Info("no runner configured, passing messages through without processing")
	}

	if err := b.ackSource(ctx, runCancel, out); err != nil {
		if isPanicError(err) {
			return err
		}
		if dashboardListenErr != nil {
			select {
			case listenErr := <-dashboardListenErr:
				return fmt.Errorf("dashboard server failed: %w", listenErr)
			default:
			}
		}
		return err
	}
	if dashboardListenErr != nil {
		select {
		case listenErr := <-dashboardListenErr:
			return fmt.Errorf("dashboard server failed: %w", listenErr)
		default:
		}
	}
	return ctx.Err()
}

func (b *EventsBridge) contextMessages(ctx context.Context, source <-chan *message.RunnerMessage) <-chan *message.RunnerMessage {
	drain := b.sourceDrain
	if drain == nil {
		drain = &sourceDrain{done: make(chan struct{})}
		b.sourceDrain = drain
	}
	messages := make(chan *message.RunnerMessage)
	go b.pumpContextMessages(ctx, source, messages, drain)
	return messages
}

func (b *EventsBridge) pumpContextMessages(ctx context.Context, source <-chan *message.RunnerMessage, messages chan<- *message.RunnerMessage, drain *sourceDrain) {
	defer close(messages)
	draining := false
	defer func() {
		if !draining {
			drain.finish()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			b.startSourceDrain(drain, source)
			draining = true
			return
		case msg, ok := <-source:
			if !ok {
				return
			}
			if !b.admitContextMessage(ctx, messages, msg) {
				b.startSourceDrain(drain, source)
				draining = true
				return
			}
		}
	}
}

func (b *EventsBridge) admitContextMessage(ctx context.Context, messages chan<- *message.RunnerMessage, msg *message.RunnerMessage) (keepReading bool) {
	parentCtx := ctx
	handedOff := false
	defer func() {
		if value := recover(); value != nil {
			err := b.panicError("event admission", value)
			if handedOff {
				b.reportPanic(err)
			} else {
				b.settlePanic(parentCtx, msg, -1, "", err)
			}
			keepReading = parentCtx.Err() == nil
		}
	}()
	if err := validateIngress(msg); err != nil {
		b.HandleError(msg, err, "admit")
		return parentCtx.Err() == nil
	}
	if b.cfg != nil && b.cfg.Source.Type != "" {
		msg.AddMetadata("source.type", b.cfg.Source.Type)
	}
	if startedAt := msg.GetRequestStartedAt(); !startedAt.IsZero() {
		if observer, ok := b.observer().(telemetry.RequestMetricsObserver); ok {
			observer.HTTPRequestQueue(time.Since(startedAt))
		}
	}
	ctx = b.admissionContext(ctx, msg)
	if b.dashboardStore != nil && b.dashboardCaptureRequested() {
		if execution := b.findOrCreateDashboardExecution(ctx, msg); execution != nil && b.sourceSlogCapture != nil {
			eventID := string(msg.GetID())
			if err := b.sourceSlogCapture.BindEvent(ctx, eventID, execution.runID); err != nil {
				b.logger.Warn("could not bind source logs to dashboard execution", "error", err)
			}
			b.sourceSlogCapture.LoggerForEvent(eventID).With("run_id", execution.runID).Info("source job emitted event")
		}
	}
	if b.metricsEnabled() {
		b.pipelineStarted.Store(msg, time.Now())
	}
	if !b.claimEvent(msg) {
		return true
	}
	select {
	case messages <- msg:
		handedOff = true
		if boundary, ok := b.observer().(telemetry.BoundaryObserver); ok {
			boundary.EventAdmitted()
		}
		return true
	case <-ctx.Done():
		b.recordUnsettledOutcome(msg, pipelineCancelledBeforeAdmission)
		return parentCtx.Err() == nil
	}
}

func (b *EventsBridge) admissionContext(ctx context.Context, msg *message.RunnerMessage) context.Context {
	if deadline, ok := msg.GetRequestDeadline(); ok {
		messageCtx, cancel := context.WithDeadline(ctx, deadline)
		msg.SetTraceContext(messageCtx)
		msg.SetTraceCancel(cancel)
		ctx = messageCtx
	}
	if b.tracer != nil {
		if carrier, ok := msg.GetOriginal().(message.TraceContextProvider); ok {
			ctx = b.tracePropagator.Extract(ctx, propagation.MapCarrier(carrier.W3CTraceContext()))
		} else if _, loaded := b.traceUnsupportedSources.LoadOrStore(b.cfg.Source.Type, struct{}{}); !loaded {
			b.logger.Warn("source does not support W3C trace extraction; starting a local root trace", "source_type", b.cfg.Source.Type)
		}
		trustedTraceContext := b.cfg.Source.TrustTraceContext || b.cfg.Source.Type == internalSourceType
		ctx = telemetry.WithTrustedRemoteContext(ctx, trustedTraceContext)
		pipelineCtx, span := b.tracer.Start(ctx, "pipeline",
			trace.WithAttributes(attribute.String("source.type", b.cfg.Source.Type)),
		)
		msg.SetTraceContext(pipelineCtx)
		msg.SetTraceCompletion(func(outcome string, err error) {
			span.SetAttributes(attribute.String("pipeline.outcome", outcome))
			if err != nil {
				span.SetStatus(codes.Error, "pipeline settlement failed")
			} else if outcome == string(pipelineFailed) || outcome == string(pipelineCancelled) || outcome == string(pipelineCancelledBeforeAdmission) || outcome == string(pipelineCancelledDuringDrain) {
				span.SetStatus(codes.Error, "pipeline did not complete successfully")
			}
			span.End()
		})
	} else {
		msg.SetTraceContext(ctx)
	}
	return ctx
}

func (b *EventsBridge) startSourceDrain(drain *sourceDrain, source <-chan *message.RunnerMessage) {
	go func() {
		defer drain.finish()
		b.drainWorkspaceMessages(source)
	}()
}

func contextMessages(ctx context.Context, source <-chan *message.RunnerMessage) <-chan *message.RunnerMessage {
	return (&EventsBridge{logger: slog.Default()}).contextMessages(ctx, source)
}

func (b *EventsBridge) drainWorkspaceMessages(source <-chan *message.RunnerMessage) {
	for msg := range source {
		b.discardSourceMessage(msg)
	}
}

func (b *EventsBridge) discardSourceMessage(msg *message.RunnerMessage) {
	defer b.recoverAndReportPanic("drain source message")
	b.recordUnsettledOutcome(msg, pipelineCancelledDuringDrain)
}

// processRunnerMessage processes a single message with the given runner and evaluators
func (b *EventsBridge) processRunnerMessage(
	ctx context.Context,
	msg *message.RunnerMessage,
	runnerIndex int,
	runner connectors.Runner,
	cfg connectors.RunnerConfig,
	ifEval *expreval.ExprEvaluator,
	filterEval *expreval.ExprEvaluator,
) (*message.RunnerMessage, bool, error) {
	return b.processRunnerMessageMode(ctx, msg, runnerIndex, runner, cfg, ifEval, filterEval, true)
}

func (b *EventsBridge) processRunnerMessageMode(
	ctx context.Context, msg *message.RunnerMessage, runnerIndex int, runner connectors.Runner,
	cfg connectors.RunnerConfig, ifEval, filterEval *expreval.ExprEvaluator, settle bool,
) (result *message.RunnerMessage, keep bool, runErr error) {
	defer func() {
		if value := recover(); value != nil {
			err := b.panicError("runner stage", value)
			result, keep, runErr = nil, false, err
			if settle {
				b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFailed)
				b.settlePanic(ctx, msg, runnerIndex, cfg.Type, err)
				runErr = nil
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		if settle {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
		}
		return nil, false, err
	}
	// Checked here and not on receipt, because an event can wait long behind another one. An event
	// that a runner has already processed continues.
	if runnerIndex == 0 && settle && b.discardExpired(msg) {
		return nil, false, nil
	}

	skip, err := b.applyRouteSelection(msg, runnerIndex, cfg)
	if err != nil {
		if settle {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to evaluate runner routes")
		}
		return nil, false, err
	}
	if skip {
		return msg, true, nil
	}

	checked, proceed, err := b.evaluateRunnerIf(ctx, msg, runnerIndex, cfg, ifEval, settle)
	if err != nil || !proceed {
		return checked, checked != nil, err
	}
	processed, keep, err := b.executeConfiguredRunnerMode(ctx, msg, runnerIndex, runner, cfg, settle)
	if err != nil || !keep {
		return processed, keep, err
	}
	return b.evaluateRunnerFilter(ctx, processed, runnerIndex, cfg, filterEval, settle)
}

// discardExpired acknowledges an event whose expiry has passed and reports whether it did.
func (b *EventsBridge) discardExpired(msg *message.RunnerMessage) bool {
	expires, ok := messageExpiry(msg)
	if !ok || expires.After(time.Now()) {
		return false
	}
	var fields []any
	if internal, ok := msg.GetOriginal().(*internalMessage); ok {
		fields = eventLogFields(internal.Metadata)
	}
	b.handleSuccessOutcome(msg, pipelineExpired, false, "event expired", fields...)
	return true
}

func (b *EventsBridge) evaluateRunnerIf(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, cfg connectors.RunnerConfig, ifEval *expreval.ExprEvaluator, settle bool) (*message.RunnerMessage, bool, error) {
	if ifEval != nil {
		pass, err := ifEval.EvalMessage(msg)
		if err != nil {
			if settle {
				return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to evaluate ifExpr, skipping runner processing", "ifExpr", cfg.IfExpr)
			}
			return nil, false, err
		}
		if err := ctx.Err(); err != nil {
			if settle {
				return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
			}
			return nil, false, err
		}
		if !pass {
			b.logger.Debug("ifExpr evaluated to false, skipping runner processing", "ifExpr", cfg.IfExpr)
			b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerSkipped)
			return msg, false, nil
		}
	}

	return msg, true, nil
}

func (b *EventsBridge) evaluateRunnerFilter(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, cfg connectors.RunnerConfig, filterEval *expreval.ExprEvaluator, settle bool) (*message.RunnerMessage, bool, error) {
	if filterEval != nil {
		pass, err := filterEval.EvalMessage(msg)
		if err != nil {
			if settle {
				return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to evaluate filterExpr, skipping message", "filterExpr", cfg.FilterExpr)
			}
			return nil, false, err
		}
		if err := ctx.Err(); err != nil {
			if settle {
				return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
			}
			return nil, false, err
		}
		if !pass {
			b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFiltered)
			if settle {
				b.handleSuccessOutcome(msg, pipelineFiltered, false, "message filtered out by filterExpr", "filterExpr", cfg.FilterExpr)
			}
			return nil, false, nil
		}
	}

	b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerSucceeded)
	return msg, true, nil
}

func (b *EventsBridge) executeConfiguredRunnerMode(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, runner connectors.Runner, cfg connectors.RunnerConfig, settle bool) (*message.RunnerMessage, bool, error) {
	if runner == nil {
		return msg, true, nil
	}
	if requirement, ok := runner.(interface{ RequiresWorkspace() bool }); ok && requirement.RequiresWorkspace() {
		neutral := false
		if mode, ok := runner.(interface{ RequiresNeutralWorkspace() bool }); ok {
			neutral = mode.RequiresNeutralWorkspace()
		}
		if err := b.prepareRunnerWorkspace(ctx, msg, neutral); err != nil {
			if settle {
				return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to prepare runner workspace")
			}
			return nil, false, err
		}
	}
	if err := b.callRunnerWithRetry(ctx, msg, runnerIndex, cfg.Type, runner, cfg.Retry); err != nil {
		if settle {
			return b.handleConfiguredRunnerFailure(ctx, msg, runnerIndex, cfg, err)
		}
		if cfg.OnError == onErrorContinue && ctx.Err() == nil && !isPanicError(err) {
			b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFailed)
			b.logger.Error("runner failed; continuing to next runner", "runner_type", cfg.Type, "runner_index", runnerIndex, "error", err)
			return msg, true, nil
		}
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		if settle {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
		}
		return nil, false, err
	}
	return msg, true, nil
}

func (b *EventsBridge) applyRouteSelection(msg *message.RunnerMessage, runnerIndex int, cfg connectors.RunnerConfig) (bool, error) {
	if b.routeMatcher != nil && runnerIndex == b.firstRouteIndex {
		if b.cfg != nil && b.cfg.Source.Type != "" {
			msg.AddMetadata("source.type", b.cfg.Source.Type)
		}
		selected, params, err := b.routeMatcher.Match(msg)
		if err != nil {
			return false, err
		}
		msg.SetRouteMatch(selected, params)
	}
	selected, resolved, params := msg.GetRouteMatch()
	if !resolved {
		return false, nil
	}
	if (cfg.Route != nil && selected != runnerIndex) || (selected >= 0 && runnerIndex > selected) {
		b.logger.Debug("runner skipped by terminal route selection", "runner_index", runnerIndex, "selected_runner_index", selected)
		b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerSkipped)
		return true, nil
	}
	if cfg.Route != nil && selected == runnerIndex {
		captured := make(map[string]string, len(params))
		for key, value := range params {
			captured["route.params."+key] = value
		}
		msg.MergeMetadata(captured)
	}
	return false, nil
}

// applyRunners applies all configured runners to the message stream
func (b *EventsBridge) applyRunners(ctx context.Context, stream rill.Stream[*message.RunnerMessage]) rill.Stream[*message.RunnerMessage] {
	out := stream

	for index, runnerItem := range b.runners {
		runner := runnerItem.Runner
		cfg := runnerItem.Config
		routines := max(cfg.Routines, 1)

		out = rill.OrderedFilterMap(out, routines, func(msg *message.RunnerMessage) (*message.RunnerMessage, bool, error) {
			return b.processRunnerMessage(ctx, msg, index, runner, cfg, runnerItem.IfEvaluator, runnerItem.FilterEvaluator)
		})
	}

	return out
}

// ackSource acknowledges messages back to the source
func (b *EventsBridge) ackSource(ctx context.Context, cancel context.CancelFunc, stream rill.Stream[*message.RunnerMessage]) error {
	var panicErr error
	streamErr := rill.ForEach(stream, 1, func(msg *message.RunnerMessage) error {
		if panicErr != nil {
			b.discardSourceMessage(msg)
			return nil
		}
		panicErr = b.ackSourceMessage(ctx, msg)
		if panicErr != nil {
			cancel()
		}
		return nil
	})
	if panicErr != nil {
		return panicErr
	}
	return streamErr
}

func (b *EventsBridge) ackSourceMessage(ctx context.Context, msg *message.RunnerMessage) (panicErr error) {
	var detached *message.RunnerMessage
	settlementStarted := false
	defer func() {
		if value := recover(); value != nil {
			panicErr = b.panicError("ack source message", value)
			b.handleAckPanic(ctx, msg, detached, settlementStarted, panicErr)
		}
	}()
	reply := b.cfg.Source.Reply
	replyData, replyPreparationErr := prepareSourceReply(msg, reply)

	if replyPreparationErr == nil && len(b.afterReplyRunners) > 0 {
		var err error
		detached, err = message.NewDetachedRunnerMessage(msg)
		if err != nil {
			b.afterReplyOutcome("dropped")
			b.logger.Error("failed to prepare afterReply job", "error", err)
		}
		if detached != nil && b.tracer != nil {
			detached.SetTraceContext(trace.ContextWithSpanContext(context.Background(), trace.SpanContextFromContext(msg.TraceContext(context.Background()))))
		}
	}
	result := settlementNotAttempted
	var settlementErr error
	if replyPreparationErr == nil {
		b.dedup.settle(msg, true)
		settlementStarted = true
		settlementErr = msg.GetOriginal().Ack(replyData)
		result = settlementSucceeded
		if settlementErr != nil {
			result = settlementFailed
			b.logger.Error("failed to ack message", "error", settlementErr, "reply", reply)
		}
	} else {
		b.logger.Error("failed to prepare reply", "error", replyPreparationErr, "reply", reply)
		b.dedup.settle(msg, false)
		if handler, ok := msg.GetOriginal().(message.ReplyPreparationFailureHandler); ok {
			settlementStarted = true
			if err := handler.ReplyPreparationFailed(replyPreparationErr); err != nil {
				b.logger.Error("failed to report reply preparation failure to source", "error", err)
			}
		}
	}
	if detached != nil && (settlementErr != nil || msg.ContextError() != nil) {
		b.logWorkspaceCloseError(detached.CloseWorkspace(), "failed to close afterReply workspace")
		detached = nil
	}
	b.finishAfterReplyHandoff(msg, detached, reply, result, settlementErr, replyPreparationErr)
	return nil
}

func (b *EventsBridge) handleAckPanic(ctx context.Context, msg, detached *message.RunnerMessage, settlementStarted bool, err error) {
	defer b.recoverAndReportPanic("clean up panicking acknowledgement")
	if detached != nil {
		defer func() {
			b.finishDashboardExecution(detached, string(pipelineFailed))
		}()
		defer func() { b.logWorkspaceCloseError(detached.CloseWorkspace(), "failed to close afterReply workspace") }()
	}
	if msg != nil {
		defer func() { b.logWorkspaceCloseError(msg.CloseWorkspace(), "failed to close panicking message workspace") }()
		defer b.pipelineStarted.Delete(msg)
	}
	if !settlementStarted {
		b.settlePanic(ctx, msg, -1, "", err)
		return
	}
	// The source may have settled the event before its callback panicked.
	b.reportPanic(err)
	b.finishDashboardExecution(msg, string(pipelineFailed))
	b.finishPipelineTrace(msg, string(pipelineFailed), err)
}

func prepareSourceReply(msg *message.RunnerMessage, reply bool) (*message.Reply, error) {
	if !reply {
		return nil, nil
	}
	data, err := msg.GetData()
	if err != nil {
		return nil, fmt.Errorf("failed to get reply data: %w", err)
	}
	metadata, err := msg.ReplyMetadata()
	if err != nil {
		return nil, fmt.Errorf("failed to get reply metadata: %w", err)
	}
	return &message.Reply{Data: data, Metadata: metadata, Response: msg.GetResponse()}, nil
}

func (b *EventsBridge) finishAfterReplyHandoff(msg, detached *message.RunnerMessage, reply bool, result string, settlementErr, replyPreparationErr error) {
	deferRun := false
	if detached != nil && b.dashboardStore != nil {
		value, exists := b.dashboardExecutions.Load(msg)
		if exists {
			b.dashboardExecutions.Delete(msg)
			b.dashboardExecutions.Store(detached, value)
			deferRun = true
		} else if b.dashboardCaptureRequested() {
			deferRun = true
		}
	}
	cleanupErr := msg.CloseWorkspace()
	b.logWorkspaceCloseError(cleanupErr, "failed to close message workspace after ack")
	if deferRun {
		b.recordSettlementOutcomeWithoutDashboardFinish(msg, pipelineCompleted, settlementAck, reply, result, settlementErr, replyPreparationErr, cleanupErr)
	} else {
		b.recordSettlementOutcome(msg, pipelineCompleted, settlementAck, reply, result, settlementErr, replyPreparationErr, cleanupErr)
	}
	if detached != nil {
		b.enqueueAfterReply(detached)
	}
}

func (b *EventsBridge) logWorkspaceCloseError(err error, operation string, fields ...any) {
	if err != nil {
		b.logger.Error(operation, append(fields, "error", err)...)
	}
}

// Close closes all connectors with retry logic
func (b *EventsBridge) Close() (closeErr error) {
	defer b.recoverOperationPanic("close pipeline", &closeErr)
	b.ignoreConnectorFaults()
	defer b.dedup.releasePending()
	var closeErrors []error
	b.drainAfterReply()
	failureRunning := b.awaitFailureDeliveryClose()

	// Close source
	if b.source != nil {
		if err := b.closeConnector(b.source.Close); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("failed to close source: %w", err))
		}
	}

	if err := b.awaitSourceDrain(); err != nil {
		closeErrors = append(closeErrors, err)
	}
	if b.sourceSlogCapture != nil {
		b.sourceSlogCapture.Close()
	}
	if b.dashboardServer != nil && !b.sharedObservability {
		b.dashboardCloseOnce.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			b.dashboardCloseErr = b.dashboardServer.Shutdown(ctx)
		})
		if b.dashboardCloseErr != nil {
			closeErrors = append(closeErrors, fmt.Errorf("failed to close dashboard: %w", b.dashboardCloseErr))
		}
	}

	workersRunning := false
	if b.afterReplyDone != nil {
		select {
		case <-b.afterReplyDone:
		default:
			workersRunning = true
		}
	}
	// An abandoned delivery may have returned while the source was closing.
	failureRunning = failureRunning && b.failureDeliveryActive()
	closeErrors = append(closeErrors, b.closeRunnersAndServices(workersRunning, failureRunning)...)

	// Log all errors
	for _, err := range closeErrors {
		b.logger.Error("close error", "error", err)
	}
	if !b.sharedObservability {
		b.metricsShutdownOnce.Do(func() {
			if b.metricsShutdown != nil {
				b.metricsShutdownErr = b.metricsShutdown()
			}
		})
	}
	if b.metricsShutdownErr != nil {
		closeErrors = append(closeErrors, fmt.Errorf("failed to shut down telemetry metrics: %w", b.metricsShutdownErr))
	}

	if len(closeErrors) > 0 {
		return fmt.Errorf("encountered %d close errors: %w", len(closeErrors), errors.Join(closeErrors...))
	}

	return nil
}

func (b *EventsBridge) closeRunnersAndServices(workersRunning, failureRunning bool) []error {
	skipShared := workersRunning || failureRunning
	runners := b.runners
	if skipShared {
		runners = append([]RunnerItem(nil), b.runners...)
	} else {
		runners = append(append(append([]RunnerItem{}, runners...), b.afterReplyRunners...), b.onFailureRunners...)
	}
	failures := make([]error, len(runners))
	var functions sync.WaitGroup
	for i, item := range runners {
		if item.Runner == nil {
			continue
		}
		closeRunner := func() {
			if err := b.closeConnector(item.Runner.Close); err != nil {
				failures[i] = fmt.Errorf("failed to close runner %d: %w", i, err)
			}
		}
		// Stopping a function container can take seconds, so the functions stop together.
		if isFunctionRunner(item.Config) {
			functions.Go(closeRunner)
		} else {
			closeRunner()
		}
	}
	functions.Wait()
	closeErrors := slices.DeleteFunc(failures, func(err error) bool { return err == nil })
	if skipShared {
		return append(closeErrors, failureClosureError(workersRunning, failureRunning))
	}
	for name, service := range b.services {
		if err := b.closeConnector(service.Close); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("failed to close service %q: %w", name, err))
		}
	}
	return closeErrors
}

func (b *EventsBridge) closeConnector(closeFunc func() error) (err error) {
	defer b.recoverOperationPanic("close connector", &err)
	return closeWithRetry(closeFunc, 3, time.Second)
}

func failureClosureError(workersRunning, failureRunning bool) error {
	cause := "onFailure delivery still active"
	if workersRunning {
		cause = "afterReply workers still running"
		if failureRunning {
			cause += " and onFailure delivery still active"
		}
	}
	return fmt.Errorf("%s; skipping afterReply and onFailure runner and shared service closure", cause)
}

func (b *EventsBridge) awaitFailureDeliveryClose() bool {
	b.failureDestinationGate()
	b.failureStateMu.Lock()
	b.failureClosing = true
	done := b.failureActiveDone
	b.failureStateMu.Unlock()
	if done == nil {
		return false
	}
	timer := time.NewTimer(b.onFailureTimeout())
	defer timer.Stop()
	select {
	case <-done:
		return false
	case <-timer.C:
		return true
	}
}

func (b *EventsBridge) failureDeliveryActive() bool {
	b.failureStateMu.Lock()
	defer b.failureStateMu.Unlock()
	return b.failureActiveDone != nil
}

func (b *EventsBridge) awaitSourceDrain() error {
	if (!b.metricsEnabled() && b.tracer == nil) || b.sourceDrain == nil {
		return nil
	}
	timeout := b.observer().ShutdownTimeout()
	if b.traceShutdownTimeout > timeout {
		timeout = b.traceShutdownTimeout
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-b.sourceDrain.done:
		return nil
	case <-timer.C:
		err := fmt.Errorf("source message drain did not complete within shutdownTimeout %s", timeout)
		if b.logger != nil {
			b.logger.Error("source message drain timed out before telemetry metrics shutdown", "timeout", timeout)
		}
		return err
	}
}

// closeWithRetry attempts to close with retries on failure
func closeWithRetry(closeFunc func() error, maxRetries int, delay time.Duration) error {
	var err error
	for i := 0; i < maxRetries; i++ {
		err = closeFunc()
		if err == nil {
			return nil
		}
		if i < maxRetries-1 {
			time.Sleep(delay)
		}
	}
	return err
}

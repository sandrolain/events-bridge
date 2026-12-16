package bridge

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/destel/rill"
	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/sandrolain/events-bridge/src/workspace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// connectorPath returns the path to a connector plugin
// loadConnectorPlugin loads the plugin for a connector type from the executable's connectors directory.
func connectorPath(connectorType string) (string, error) {
	return utils.ConnectorPluginPath(connectorType)
}

func loadConnectorPlugin[R any](connectorType string, method string, configMethod string, options map[string]any) (R, error) {
	path, err := utils.ConnectorPluginPath(connectorType)
	if err != nil {
		var zero R
		return zero, err
	}
	return utils.LoadPluginAndConfig[R](path, method, configMethod, options)
}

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
	runnerSkipped                    runnerOutcome   = "skipped"
	runnerSucceeded                  runnerOutcome   = "succeeded"
	runnerFailed                     runnerOutcome   = "failed"
	runnerCancelled                  runnerOutcome   = "cancelled"
	runnerFiltered                   runnerOutcome   = "filtered"
	pipelineFiltered                 pipelineOutcome = "filtered"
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
	cfg                         *config.Config
	logger                      *slog.Logger
	source                      connectors.Source
	services                    map[string]connectors.Service
	runners                     []RunnerItem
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
}

type sourceDrain struct {
	done chan struct{}
	once sync.Once
}

type dashboardExecution struct {
	mu          sync.Mutex
	runID       string
	publication string
	captureErr  string
	attempts    map[int]int
}

type dashboardBoundary struct {
	base      telemetry.BoundaryObserver
	execution *dashboardExecution
}

func (b dashboardBoundary) EventAdmitted() {
	if b.base != nil {
		b.base.EventAdmitted()
	}
}
func (b dashboardBoundary) Publication(outcome string) {
	if b.base != nil {
		b.base.Publication(outcome)
	}
	b.execution.mu.Lock()
	b.execution.publication = outcome
	b.execution.mu.Unlock()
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
	ackErr := msg.GetOriginal().Ack(nil)
	cleanupErr := msg.CloseWorkspace()
	result := settlementSucceeded
	if ackErr != nil {
		result = settlementFailed
		b.logger.Error("failed to ack message after "+operation, "error", ackErr)
	}
	if cleanupErr != nil {
		b.logger.Error("failed to close message workspace after ack", "error", cleanupErr)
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
	nakErr := msg.GetOriginal().Nak()
	cleanupErr := msg.CloseWorkspace()
	result := settlementSucceeded
	if nakErr != nil {
		result = settlementFailed
		b.logger.Error("failed to nak message after "+operation, "error", nakErr)
	}
	if cleanupErr != nil {
		b.logger.Error("failed to close message workspace after nak", "error", cleanupErr)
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
	b.finishDashboardExecution(msg, string(outcome))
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
	err := runner.Process(ctx, message.NewRunnerInput(msg))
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

func (b *EventsBridge) prepareDashboardCapture(ctx context.Context, msg *message.RunnerMessage, index int, runnerType string, observer telemetry.Observer) (context.Context, *dashboard.Capture, *dashboard.SlogCapture, *dashboardExecution, time.Time, int) {
	var execution *dashboardExecution
	var capture *dashboard.Capture
	var slogCapture *dashboard.SlogCapture
	var started time.Time
	attempt := 0
	if b.dashboardStore != nil && index >= 0 && index < len(b.cfg.Runners) {
		runnerConfig := b.cfg.Runners[index]
		captureOutput := runnerType == "docker" && dashboardCaptureEnabled(runnerConfig.Options)
		if captureOutput || runnerConfig.CaptureLogs {
			execution = b.findOrCreateDashboardExecution(ctx, msg)
			if execution != nil {
				execution.mu.Lock()
				execution.attempts[index]++
				attempt = execution.attempts[index]
				execution.mu.Unlock()
				started = time.Now().UTC()
				if captureOutput {
					capture = dashboard.NewCapture(b.dashboardStore, execution.runID)
					ctx = connectors.WithLogSink(ctx, captureLogSink{capture})
				}
				if runnerConfig.CaptureLogs {
					componentID := runnerLogComponentID(index, runnerType)
					slogCapture = dashboard.NewSlogCapture(b.dashboardStore, componentID, "runner", b.logger)
					logger := slogCapture.Logger().With("run_id", execution.runID, "job_id", componentID, "attempt", attempt)
					ctx = connectors.WithLogger(ctx, logger)
				}
			}
		}
	}
	if execution == nil {
		if value, ok := b.dashboardExecutions.Load(msg); ok {
			var valid bool
			execution, valid = value.(*dashboardExecution)
			if !valid {
				b.logger.Warn("invalid dashboard execution state")
			}
		}
	}
	if execution != nil {
		base, hasBoundary := observer.(telemetry.BoundaryObserver)
		if !hasBoundary {
			base = nil
		}
		ctx = telemetry.WithBoundaryObserver(ctx, dashboardBoundary{base: base, execution: execution})
	}
	return ctx, capture, slogCapture, execution, started, attempt
}

func (b *EventsBridge) findOrCreateDashboardExecution(ctx context.Context, msg *message.RunnerMessage) *dashboardExecution {
	if value, ok := b.dashboardExecutions.Load(msg); ok {
		execution, valid := value.(*dashboardExecution)
		if valid {
			return execution
		}
		b.logger.Warn("invalid dashboard execution state")
		return nil
	}
	metadata, err := msg.GetMetadata()
	if err != nil {
		b.logger.Warn("could not read dashboard Git metadata", "error", err)
	}
	runID, err := dashboard.NewRunID()
	if err != nil {
		b.logger.Warn("could not create dashboard execution id", "error", err)
		return nil
	}
	repositoryURL := metadata["git.import.repository"]
	if repositoryURL == "" {
		repositoryURL = metadata["git.url"]
	}
	commit := metadata["git.import.commit"]
	if commit == "" {
		commit = metadata["git.commit"]
	}
	if err := b.dashboardStore.CreateRun(ctx, dashboard.Run{ID: runID, StartedAt: time.Now().UTC(), RepositoryURL: dashboard.Redact(repositoryURL), Commit: commit, Stages: b.dashboardStages()}); err != nil {
		b.logger.Warn("could not create dashboard execution record", "error", err)
		return nil
	}
	execution := &dashboardExecution{runID: runID, publication: "unknown", attempts: make(map[int]int)}
	value, loaded := b.dashboardExecutions.LoadOrStore(msg, execution)
	if loaded {
		actual, ok := value.(*dashboardExecution)
		if ok {
			return actual
		}
	}
	return execution
}

func (b *EventsBridge) dashboardStages() []dashboard.Stage {
	if b.cfg == nil {
		return []dashboard.Stage{}
	}
	stages := make([]dashboard.Stage, 0, 1+len(b.cfg.Runners))
	if b.cfg.Source.Type != "" {
		stages = append(stages, dashboard.Stage{Kind: "source", Type: b.cfg.Source.Type})
	}
	for index, runner := range b.cfg.Runners {
		stages = append(stages, dashboard.Stage{Kind: "runner", Index: index, Type: runner.Type})
	}
	return stages
}

func (b *EventsBridge) finishDashboardAttempt(capture *dashboard.Capture, execution *dashboardExecution, index int, runnerType string, attemptNumber int, started time.Time, runErr error) {
	if execution == nil || started.IsZero() {
		return
	}
	var captureErr error
	if capture != nil {
		captureErr = capture.Close()
	}
	outcome := "succeeded"
	if runErr != nil {
		outcome = "failed"
	}
	captureError := ""
	if capture != nil {
		captureError = dashboard.Redact(capture.ErrorText())
	}
	if captureErr != nil {
		captureError = dashboard.Redact(captureErr.Error())
	}
	finished := time.Now().UTC()
	attempt := dashboard.Attempt{RunnerIndex: index, RunnerType: runnerType, Number: attemptNumber, StartedAt: started, FinishedAt: finished, DurationMS: finished.Sub(started).Milliseconds(), Outcome: outcome}
	if runErr != nil {
		attempt.Error = dashboard.Redact(runErr.Error())
	}
	if err := b.dashboardStore.SaveAttempt(context.Background(), execution.runID, attempt); err != nil {
		b.logger.Warn("could not save dashboard execution attempt", "error", err)
	}
	if captureError != "" {
		execution.mu.Lock()
		execution.captureErr = captureError
		execution.mu.Unlock()
	}
}

func (b *EventsBridge) finishDashboardExecution(msg *message.RunnerMessage, outcome string) {
	if msg == nil {
		return
	}
	value, ok := b.dashboardExecutions.LoadAndDelete(msg)
	if !ok || b.dashboardStore == nil {
		return
	}
	execution, valid := value.(*dashboardExecution)
	if !valid {
		b.logger.Warn("invalid dashboard execution state")
		return
	}
	execution.mu.Lock()
	publication, captureErr := execution.publication, execution.captureErr
	execution.mu.Unlock()
	if err := b.dashboardStore.FinishRun(context.Background(), execution.runID, outcome, publication, captureErr, time.Now().UTC()); err != nil {
		b.logger.Warn("could not finish dashboard execution record", "error", err)
	}
}

func (b *EventsBridge) dashboardCaptureRequested() bool {
	if b.cfg == nil {
		return false
	}
	if b.cfg.Source.CaptureLogs {
		return true
	}
	for _, runner := range b.cfg.Runners {
		if runner.CaptureLogs || (runner.Type == "docker" && dashboardCaptureEnabled(runner.Options)) {
			return true
		}
	}
	return false
}

func sourceLogComponentID(sourceType string) string {
	return "source-" + sourceType + "-0"
}

func runnerLogComponentID(index int, runnerType string) string {
	return fmt.Sprintf("runner-%d-%s", index, runnerType)
}

func dashboardCaptureEnabled(options map[string]any) bool {
	value, ok := options["captureOutput"].(bool)
	return ok && value
}

func runnerRetryDelay(cfg connectors.RunnerRetryConfig, retry int) time.Duration {
	delay := cfg.InitialDelay
	if delay <= 0 {
		delay = 100 * time.Millisecond
	}
	maxDelay := cfg.MaxDelay
	if maxDelay <= 0 {
		maxDelay = 5 * time.Second
	}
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
	attempts := cfg.MaxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = b.callRunner(ctx, msg, index, runnerType, runner)
		if err == nil || attempt == attempts {
			return err
		}
		delay := runnerRetryDelay(cfg, attempt)
		b.logger.Warn("runner processing failed; retrying", "runner_type", runnerType, "attempt", attempt, "max_attempts", attempts, "retry_delay", delay, "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func (b *EventsBridge) handleConfiguredRunnerFailure(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, cfg connectors.RunnerConfig, err error) (*message.RunnerMessage, bool, error) {
	if cfg.OnError == "continue" && ctx.Err() == nil {
		b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFailed)
		b.logger.Error("runner failed; continuing to next runner", "runner_type", cfg.Type, "error", err)
		return msg, true, nil
	}
	return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
}

func (b *EventsBridge) recordUnsettledOutcome(msg *message.RunnerMessage, outcome pipelineOutcome) {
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
	b.finishDashboardExecution(msg, string(outcome))
	b.finishPipelineTrace(msg, string(outcome), nil)
	if b.metricsEnabled() {
		b.pipelineStarted.Delete(msg)
	}
	if msg == nil {
		return
	}
	if err := msg.CloseWorkspace(); err != nil {
		b.logger.Warn("failed to close cancelled message workspace", "error", err, "pipeline_outcome", outcome)
	}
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

	bridge := &EventsBridge{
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
		services:             make(map[string]connectors.Service),
	}
	if err := bridge.initializeServices(); err != nil {
		if shutdownErr := components.shutdown(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry after service initialization error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("services init: %w", err)
	}

	if err := bridge.initializeRunnerExpressions(); err != nil {
		if shutdownErr := components.shutdown(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after startup error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("runner expressions init: %w", err)
	}

	if err := bridge.initializeSource(); err != nil {
		if shutdownErr := components.shutdown(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after startup error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("source init: %w", err)
	}

	if err := bridge.initializeRunners(); err != nil {
		if shutdownErr := components.shutdown(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after startup error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("runners init: %w", err)
	}
	bridge.logUnsupportedTraceRunners()

	return bridge, nil
}

func (b *EventsBridge) logUnsupportedTraceRunners() {
	if b.tracer == nil {
		return
	}
	for index, item := range b.runners {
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
	components.shutdown = func() error {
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
		if components.store != nil {
			if err := components.store.Close(); err != nil {
				shutdownErrors = append(shutdownErrors, err)
			}
		}
		return errors.Join(shutdownErrors...)
	}
	return components, nil
}

func initDashboardComponents(cfg config.DashboardConfig, components *observabilityComponents, shutdownMetrics, shutdownTraces func() error) error {
	if !cfg.Enabled {
		return nil
	}
	window, err := time.ParseDuration(cfg.MetricsWindow)
	if err != nil {
		return errors.Join(fmt.Errorf("dashboard metrics window: %w", err), shutdownMetrics(), shutdownTraces())
	}
	interval, err := time.ParseDuration(cfg.SampleInterval)
	if err != nil {
		return errors.Join(fmt.Errorf("dashboard sample interval: %w", err), shutdownMetrics(), shutdownTraces())
	}
	components.localMetrics, err = telemetry.NewLocalMetrics(window, interval)
	if err != nil {
		return errors.Join(fmt.Errorf("dashboard local metrics init: %w", err), shutdownMetrics(), shutdownTraces())
	}
	components.store, err = dashboard.OpenStore(cfg)
	if err != nil {
		return errors.Join(fmt.Errorf("dashboard store init: %w", err), components.localMetrics.Shutdown(), shutdownMetrics(), shutdownTraces())
	}
	components.server = dashboard.NewServer(components.store, components.localMetrics)
	return nil
}

func (b *EventsBridge) initializeRunnerExpressions() error {
	routeMatcher, firstRouteIndex, err := newRouteMatcher(b.cfg.Runners)
	if err != nil {
		return fmt.Errorf("runner routes: %w", err)
	}
	b.routeMatcher = routeMatcher
	b.firstRouteIndex = firstRouteIndex

	for i, cfg := range b.cfg.Runners {
		ifEvaluator, err := expreval.NewExprEvaluator(cfg.IfExpr)
		if err != nil {
			return fmt.Errorf("runner %d ifExpr: %w", i, err)
		}

		filterEvaluator, err := expreval.NewExprEvaluator(cfg.FilterExpr)
		if err != nil {
			return fmt.Errorf("runner %d filterExpr: %w", i, err)
		}

		b.runners[i] = RunnerItem{
			Config:          cfg,
			IfEvaluator:     ifEvaluator,
			FilterEvaluator: filterEvaluator,
		}
	}
	return nil
}

func (b *EventsBridge) initializeServices() error {
	for _, cfg := range b.cfg.Services {
		if _, exists := b.services[cfg.Name]; exists {
			return fmt.Errorf("duplicate service name %q", cfg.Name)
		}
		service, err := loadConnectorPlugin[connectors.Service](cfg.Type, connectors.NewServiceMethodName, connectors.NewServiceConfigName, cfg.Options)
		if err != nil {
			return fmt.Errorf("create service %q: %w", cfg.Name, err)
		}
		b.services[cfg.Name] = service
	}
	return nil
}

// initializeSource creates and configures the source connector
func (b *EventsBridge) initializeSource() error {
	b.logger.Info("creating source", "type", b.cfg.Source.Type, "buffer", b.cfg.Source.Buffer)

	source, err := loadConnectorPlugin[connectors.Source](
		b.cfg.Source.Type,
		connectors.NewSourceMethodName,
		connectors.NewSourceConfigName,
		b.cfg.Source.Options,
	)
	if err != nil {
		return fmt.Errorf("failed to create source: %w", err)
	}

	b.source = source
	b.logSourceSettlementCapabilities()
	return nil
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

		var runner connectors.Runner
		var err error

		if runnerConfig.Type != "pass" {
			runner, err = loadConnectorPlugin[connectors.Runner](
				runnerConfig.Type,
				connectors.NewRunnerMethodName,
				connectors.NewRunnerConfigName,
				runnerConfig.Options,
			)
			if err != nil {
				return fmt.Errorf("failed to create runner %d: %w", i, err)
			}
			if err := b.configureRunnerServices(i, runner, runnerConfig); err != nil {
				return err
			}
		}

		b.runners[i].Runner = runner
	}

	return nil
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
		operations := make(map[string]bool, len(grant.Operations))
		for _, operation := range grant.Operations {
			if operation != "get" || !supportsLookup {
				return fmt.Errorf("runner %d service %q does not support operation %q", index, alias, operation)
			}
			operations[operation] = true
		}
		bindings[alias] = connectors.ServiceBinding{Operations: operations, KeyValue: reader}
	}
	if err := consumer.ConfigureServices(bindings); err != nil {
		return fmt.Errorf("configure services for runner %d: %w", index, err)
	}
	return nil
}

// Run starts the event bridge and processes messages until context is cancelled
func (b *EventsBridge) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	dashboardListenErr, stopDashboard := b.startDashboard(ctx, runCancel)
	defer stopDashboard()

	// Start message production from source
	sourceComponentID := sourceLogComponentID(b.cfg.Source.Type)
	sourceLogger := b.logger.With("component_id", sourceComponentID, "component_type", "source")
	sourceCtx := connectors.WithLogger(ctx, sourceLogger)
	if b.dashboardStore != nil && b.cfg.Source.CaptureLogs {
		b.sourceSlogCapture = dashboard.NewSlogCapture(b.dashboardStore, sourceComponentID, "source", b.logger)
		sourceCtx = connectors.WithLogger(ctx, b.sourceSlogCapture.Logger())
	}
	sourceCtx = telemetry.WithRequestMetricsObserver(sourceCtx, b.observer())
	c, err := b.source.Produce(sourceCtx, b.cfg.Source.Buffer)
	if err != nil {
		return fmt.Errorf("failed to produce messages from source: %w", err)
	}
	b.sourceDrain = &sourceDrain{done: make(chan struct{})}

	out := rill.FromChan(b.contextMessages(ctx, c), nil)
	defer rill.Drain(out)

	// Apply runner pipeline if configured
	if len(b.runners) > 0 {
		b.logger.Info("runner starting to consume messages from source")
		out = b.applyRunners(ctx, out)
	} else {
		b.logger.Info("no runner configured, passing messages through without processing")
	}

	if err := b.ackSource(out); err != nil {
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

func (b *EventsBridge) startDashboard(ctx context.Context, cancel context.CancelFunc) (<-chan error, func()) {
	if b.dashboardServer == nil {
		return nil, func() {}
	}
	listenErrors := make(chan error, 1)
	go func() {
		if err := b.dashboardServer.Listen(b.cfg.Dashboard.Address); err != nil {
			listenErrors <- err
			cancel()
		}
	}()
	cleanup := time.NewTicker(time.Hour)
	go func() {
		defer cleanup.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-cleanup.C:
				cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				if err := b.dashboardStore.Cleanup(cleanupCtx, now); err != nil {
					b.logger.Warn("dashboard history cleanup failed", "error", err)
				}
				stop()
			}
		}
	}()
	stopServer := func() {
		b.dashboardCloseOnce.Do(func() {
			shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			b.dashboardCloseErr = b.dashboardServer.Shutdown(shutdownCtx)
			if b.dashboardCloseErr != nil {
				b.logger.Warn("dashboard server shutdown failed", "error", b.dashboardCloseErr)
			}
		})
	}
	return listenErrors, stopServer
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

func (b *EventsBridge) admitContextMessage(ctx context.Context, messages chan<- *message.RunnerMessage, msg *message.RunnerMessage) bool {
	parentCtx := ctx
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
		ctx = telemetry.WithTrustedRemoteContext(ctx, b.cfg.Source.TrustTraceContext)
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
	select {
	case messages <- msg:
		if boundary, ok := b.observer().(telemetry.BoundaryObserver); ok {
			boundary.EventAdmitted()
		}
		return true
	case <-ctx.Done():
		b.recordUnsettledOutcome(msg, pipelineCancelledBeforeAdmission)
		return parentCtx.Err() == nil
	}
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
		b.recordUnsettledOutcome(msg, pipelineCancelledDuringDrain)
	}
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
	if err := ctx.Err(); err != nil {
		return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
	}

	skip, err := b.applyRouteSelection(msg, runnerIndex, cfg)
	if err != nil {
		return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to evaluate runner routes")
	}
	if skip {
		return msg, true, nil
	}

	// Evaluate if condition
	if ifEval != nil {
		pass, err := ifEval.EvalMessage(msg)
		if err != nil {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to evaluate ifExpr, skipping runner processing", "ifExpr", cfg.IfExpr)
		}
		if err := ctx.Err(); err != nil {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
		}
		if !pass {
			b.logger.Debug("ifExpr evaluated to false, skipping runner processing", "ifExpr", cfg.IfExpr)
			b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerSkipped)
			return msg, true, nil
		}
	}

	processed, keep, err := b.executeConfiguredRunner(ctx, msg, runnerIndex, runner, cfg)
	if err != nil || !keep {
		return processed, keep, err
	}
	msg = processed

	// Evaluate filter condition
	if filterEval != nil {
		pass, err := filterEval.EvalMessage(msg)
		if err != nil {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to evaluate filterExpr, skipping message", "filterExpr", cfg.FilterExpr)
		}
		if err := ctx.Err(); err != nil {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
		}
		if !pass {
			b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerFiltered)
			b.handleSuccessOutcome(msg, pipelineFiltered, false, "message filtered out by filterExpr", "filterExpr", cfg.FilterExpr)
			return nil, false, nil
		}
	}

	b.recordRunnerOutcome(runnerIndex, cfg.Type, runnerSucceeded)
	return msg, true, nil
}

func (b *EventsBridge) executeConfiguredRunner(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, runner connectors.Runner, cfg connectors.RunnerConfig) (*message.RunnerMessage, bool, error) {
	if runner == nil {
		return msg, true, nil
	}
	if requirement, ok := runner.(interface{ RequiresWorkspace() bool }); ok && requirement.RequiresWorkspace() {
		neutral := false
		if mode, ok := runner.(interface{ RequiresNeutralWorkspace() bool }); ok {
			neutral = mode.RequiresNeutralWorkspace()
		}
		if err := b.prepareRunnerWorkspace(ctx, msg, neutral); err != nil {
			return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "failed to prepare runner workspace")
		}
	}
	if err := b.callRunnerWithRetry(ctx, msg, runnerIndex, cfg.Type, runner, cfg.Retry); err != nil {
		return b.handleConfiguredRunnerFailure(ctx, msg, runnerIndex, cfg, err)
	}
	if err := ctx.Err(); err != nil {
		return b.handleRunnerErrorOutcome(ctx, msg, runnerIndex, cfg.Type, err, "error processing message")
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

func (b *EventsBridge) prepareRunnerWorkspace(ctx context.Context, msg *message.RunnerMessage, neutral bool) error {
	var err error
	if neutral {
		err = b.ensureNeutralWorkspace(ctx, msg)
	} else {
		err = b.ensureWorkspace(ctx, msg)
	}
	if err != nil {
		return fmt.Errorf("create message workspace: %w", err)
	}
	payload, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("read current runner payload: %w", err)
	}
	w := msg.GetWorkspace()
	if err := w.RefreshPayload(payload, payload != nil); err != nil {
		return fmt.Errorf("refresh runner payload: %w", err)
	}
	w.InvalidatePatch()
	return nil
}

func (b *EventsBridge) ensureWorkspace(ctx context.Context, msg *message.RunnerMessage) error {
	return b.ensureWorkspaceMode(ctx, msg, false)
}

func (b *EventsBridge) ensureNeutralWorkspace(ctx context.Context, msg *message.RunnerMessage) error {
	return b.ensureWorkspaceMode(ctx, msg, true)
}

func (b *EventsBridge) ensureWorkspaceMode(ctx context.Context, msg *message.RunnerMessage, neutral bool) error {
	if msg.GetWorkspace() != nil {
		return nil
	}
	metadata, err := msg.GetMetadata()
	if err != nil {
		return fmt.Errorf("read workspace metadata: %w", err)
	}
	var setup workspaceSetup
	if neutral && !hasLegacyRepositoryReference(metadata, b.cfg.Workspace) {
		setup.tempDir, setup.policy, setup.maxSnapshotBytes = workspacePolicy(b.cfg.Workspace)
	} else {
		setup, err = b.resolveWorkspaceSetup(metadata)
		if err != nil {
			return err
		}
	}
	sourceData, err := msg.GetSourceData()
	if err != nil {
		return fmt.Errorf("read original source data for workspace: %w", err)
	}
	payload, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("read current pipeline payload for workspace: %w", err)
	}
	messageID := hex.EncodeToString(msg.GetID())
	audit := func(event workspace.AuditEvent) {
		b.logger.Debug("workspace file operation",
			"messageId", messageID,
			"repositoryId", setup.repositoryID,
			"commit", setup.commitID,
			"operation", event.Operation,
			"path", event.Path,
			"bytes", event.Bytes,
			"error", event.Err,
		)
	}
	var w *workspace.Workspace
	if setup.repositoryID == "" {
		w, err = workspace.NewTemp(setup.tempDir, setup.policy, audit)
	} else {
		w, err = workspace.NewGitSnapshot(ctx, setup.tempDir, setup.repositoryID, setup.repositoryPath, setup.commitID, setup.policy, setup.maxSnapshotBytes, audit)
	}
	if err != nil {
		return err
	}
	if err := attachWorkspaceEventData(w, sourceData); err != nil {
		return errors.Join(err, w.Close())
	}
	if err := attachWorkspaceSourceFiles(w, msg); err != nil {
		return errors.Join(err, w.Close())
	}
	if err := attachWorkspacePayload(w, payload); err != nil {
		return errors.Join(err, w.Close())
	}
	msg.SetWorkspace(w)
	return nil
}

func hasLegacyRepositoryReference(metadata map[string]string, cfg *config.WorkspaceConfig) bool {
	repositoryKey := "git.repository"
	if cfg != nil && cfg.RepositoryMetadataKey != "" {
		repositoryKey = cfg.RepositoryMetadataKey
	}
	repositoryID := metadata[repositoryKey]
	return repositoryID != "" && !strings.Contains(repositoryID, "://")
}

type workspaceSetup struct {
	repositoryID     string
	commitID         string
	repositoryPath   string
	tempDir          string
	maxSnapshotBytes int64
	policy           workspace.Policy
}

func (b *EventsBridge) resolveWorkspaceSetup(metadata map[string]string) (workspaceSetup, error) {
	cfg := b.cfg.Workspace
	repositoryKey, commitKey := "git.repository", "git.commit"
	if cfg != nil {
		if cfg.RepositoryMetadataKey != "" {
			repositoryKey = cfg.RepositoryMetadataKey
		}
		if cfg.CommitMetadataKey != "" {
			commitKey = cfg.CommitMetadataKey
		}
	}
	setup := workspaceSetup{repositoryID: metadata[repositoryKey], commitID: metadata[commitKey]}
	if setup.repositoryID != "" && setup.commitID == "" {
		return workspaceSetup{}, fmt.Errorf("workspace Git context requires both metadata keys %q and %q", repositoryKey, commitKey)
	}
	if setup.repositoryID != "" {
		if cfg == nil || len(cfg.Repositories) == 0 {
			return workspaceSetup{}, fmt.Errorf("workspace repositories are not configured for metadata %q", repositoryKey)
		}
		var ok bool
		setup.repositoryPath, ok = cfg.Repositories[setup.repositoryID]
		if !ok {
			return workspaceSetup{}, fmt.Errorf("message metadata %q identifies unconfigured repository %q", repositoryKey, setup.repositoryID)
		}
	}
	setup.tempDir, setup.policy, setup.maxSnapshotBytes = workspacePolicy(cfg)
	return setup, nil
}

func workspacePolicy(cfg *config.WorkspaceConfig) (string, workspace.Policy, int64) {
	if cfg == nil {
		return "", workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxRead: 1 << 20, MaxWrite: 1 << 20}, 0
	}
	readPaths, writePaths := cfg.ReadPaths, cfg.WritePaths
	if len(readPaths) == 0 {
		readPaths = []string{"."}
	}
	if len(writePaths) == 0 {
		writePaths = []string{"."}
	}
	maxRead, maxWrite := cfg.MaxReadBytes, cfg.MaxWriteBytes
	if maxRead <= 0 {
		maxRead = 1 << 20
	}
	if maxWrite <= 0 {
		maxWrite = 1 << 20
	}
	return cfg.TempDir, workspace.Policy{ReadPaths: readPaths, WritePaths: writePaths, MaxRead: maxRead, MaxWrite: maxWrite, MaxPatch: cfg.MaxPatchBytes}, cfg.MaxSnapshotBytes
}

func attachWorkspaceEventData(w *workspace.Workspace, data []byte) error {
	if data == nil {
		return nil
	}
	if err := w.SetEventData(data); err != nil {
		return fmt.Errorf("attach original source data to workspace: %w", err)
	}
	return nil
}

func attachWorkspaceSourceFiles(w *workspace.Workspace, msg *message.RunnerMessage) error {
	provider, ok := msg.GetOriginal().(message.SourceFilesProvider)
	if !ok {
		return nil
	}
	for _, file := range provider.GetSourceFiles() {
		if err := w.WriteFile(file.Path, file.Data); err != nil {
			return fmt.Errorf("attach source file %q to workspace: %w", file.Path, err)
		}
	}
	return nil
}

func attachWorkspacePayload(w *workspace.Workspace, payload []byte) error {
	if payload == nil {
		return nil
	}
	if err := w.SetPayload(payload); err != nil {
		return fmt.Errorf("attach current pipeline payload to workspace: %w", err)
	}
	return nil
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
func (b *EventsBridge) ackSource(stream rill.Stream[*message.RunnerMessage]) error {
	return rill.ForEach(stream, 1, func(msg *message.RunnerMessage) error {
		reply := b.cfg.Source.Reply
		var replyData *message.Reply
		var replyPreparationErr error
		if reply {
			data, err := msg.GetData()
			if err != nil {
				replyPreparationErr = fmt.Errorf("failed to get reply data: %w", err)
			} else {
				metadata, err := msg.ReplyMetadata()
				if err != nil {
					replyPreparationErr = fmt.Errorf("failed to get reply metadata: %w", err)
				} else {
					replyData = &message.Reply{
						Data:     data,
						Metadata: metadata,
						Response: msg.GetResponse(),
					}
				}
			}
		}

		result := settlementNotAttempted
		var settlementErr error
		if replyPreparationErr == nil {
			settlementErr = msg.GetOriginal().Ack(replyData)
			result = settlementSucceeded
			if settlementErr != nil {
				result = settlementFailed
				b.logger.Error("failed to ack message", "error", settlementErr, "reply", reply)
			}
		} else {
			b.logger.Error("failed to prepare reply", "error", replyPreparationErr, "reply", reply)
			if handler, ok := msg.GetOriginal().(message.ReplyPreparationFailureHandler); ok {
				if err := handler.ReplyPreparationFailed(replyPreparationErr); err != nil {
					b.logger.Error("failed to report reply preparation failure to source", "error", err)
				}
			}
		}
		cleanupErr := msg.CloseWorkspace()
		if cleanupErr != nil {
			b.logger.Error("failed to close message workspace after ack", "error", cleanupErr)
		}
		b.recordSettlementOutcome(msg, pipelineCompleted, settlementAck, reply, result, settlementErr, replyPreparationErr, cleanupErr)
		return nil
	})
}

// Close closes all connectors with retry logic
func (b *EventsBridge) Close() error {
	var closeErrors []error

	// Close source
	if b.source != nil {
		if err := closeWithRetry(b.source.Close, 3, time.Second); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("failed to close source: %w", err))
		}
	}

	if err := b.awaitSourceDrain(); err != nil {
		closeErrors = append(closeErrors, err)
	}
	if b.sourceSlogCapture != nil {
		b.sourceSlogCapture.Close()
	}
	if b.dashboardServer != nil {
		b.dashboardCloseOnce.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			b.dashboardCloseErr = b.dashboardServer.Shutdown(ctx)
		})
		if b.dashboardCloseErr != nil {
			closeErrors = append(closeErrors, fmt.Errorf("failed to close dashboard: %w", b.dashboardCloseErr))
		}
	}

	// Close all runners
	for i, runnerItem := range b.runners {
		if runnerItem.Runner != nil {
			if err := closeWithRetry(runnerItem.Runner.Close, 3, time.Second); err != nil {
				closeErrors = append(closeErrors, fmt.Errorf("failed to close runner %d: %w", i, err))
			}
		}
	}
	for name, service := range b.services {
		if err := closeWithRetry(service.Close, 3, time.Second); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("failed to close service %q: %w", name, err))
		}
	}

	// Log all errors
	for _, err := range closeErrors {
		b.logger.Error("close error", "error", err)
	}
	b.metricsShutdownOnce.Do(func() {
		if b.metricsShutdown != nil {
			b.metricsShutdownErr = b.metricsShutdown()
		}
	})
	if b.metricsShutdownErr != nil {
		closeErrors = append(closeErrors, fmt.Errorf("failed to shut down telemetry metrics: %w", b.metricsShutdownErr))
	}

	if len(closeErrors) > 0 {
		return fmt.Errorf("encountered %d close errors: %w", len(closeErrors), errors.Join(closeErrors...))
	}

	return nil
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

// captureLogSink adapts a dashboard capture to the runner log sink.
type captureLogSink struct{ capture *dashboard.Capture }

func (s captureLogSink) Writer(stream string) io.Writer { return s.capture.Writer(stream) }

package bridge

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/destel/rill"
	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/sandrolain/events-bridge/src/workspace"
)

// connectorPath returns the path to a connector plugin
func connectorPath(connectorType string) string {
	return fmt.Sprintf("./connectors/%s.so", strings.ToLower(connectorType))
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
	runners                     []RunnerItem
	settlementCapabilities      connectors.SettlementCapabilities
	settlementCapabilitiesKnown bool
	metrics                     telemetry.Observer
	metricsShutdown             func() error
	metricsShutdownOnce         sync.Once
	metricsShutdownErr          error
	sourceDrain                 *sourceDrain
	pipelineStarted             sync.Map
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
	if b.metricsEnabled() {
		if started, ok := b.pipelineStarted.LoadAndDelete(msg); ok {
			if startedAt, isTime := started.(time.Time); isTime {
				b.observer().PipelineDuration(string(outcome), time.Since(startedAt))
			}
		}
	}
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
	observer := b.observer()
	if !observer.Enabled() {
		return runner.Process(ctx, message.NewRunnerInput(msg))
	}
	started := time.Now()
	observer.RunnerInFlight(index, runnerType, 1)
	defer observer.RunnerInFlight(index, runnerType, -1)
	err := runner.Process(ctx, message.NewRunnerInput(msg))
	observer.RunnerCall(index, runnerType, time.Since(started))
	return err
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
	observer, shutdownMetrics, err := telemetry.NewMetrics(cfg.Telemetry.Metrics, logger)
	if err != nil {
		return nil, fmt.Errorf("metrics init: %w", err)
	}

	bridge := &EventsBridge{
		cfg:             cfg,
		logger:          logger,
		runners:         make([]RunnerItem, len(cfg.Runners)),
		metrics:         observer,
		metricsShutdown: shutdownMetrics,
	}

	if err := bridge.initializeRunnerExpressions(); err != nil {
		if shutdownErr := shutdownMetrics(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after startup error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("runner expressions init: %w", err)
	}

	if err := bridge.initializeSource(); err != nil {
		if shutdownErr := shutdownMetrics(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after startup error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("source init: %w", err)
	}

	if err := bridge.initializeRunners(); err != nil {
		if shutdownErr := shutdownMetrics(); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after startup error", "error", shutdownErr)
		}
		return nil, fmt.Errorf("runners init: %w", err)
	}

	return bridge, nil
}

func (b *EventsBridge) initializeRunnerExpressions() error {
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

// initializeSource creates and configures the source connector
func (b *EventsBridge) initializeSource() error {
	b.logger.Info("creating source", "type", b.cfg.Source.Type, "buffer", b.cfg.Source.Buffer)

	source, err := utils.LoadPluginAndConfig[connectors.Source](
		connectorPath(b.cfg.Source.Type),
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
			runner, err = utils.LoadPluginAndConfig[connectors.Runner](
				connectorPath(runnerConfig.Type),
				connectors.NewRunnerMethodName,
				connectors.NewRunnerConfigName,
				runnerConfig.Options,
			)
			if err != nil {
				return fmt.Errorf("failed to create runner %d: %w", i, err)
			}
		}

		b.runners[i].Runner = runner
	}

	return nil
}

// Run starts the event bridge and processes messages until context is cancelled
func (b *EventsBridge) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// Start message production from source
	c, err := b.source.Produce(b.cfg.Source.Buffer)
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
		return err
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
	go func() {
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
				draining = true
				go func() {
					defer drain.finish()
					b.drainWorkspaceMessages(source)
				}()
				return
			case msg, ok := <-source:
				if !ok {
					return
				}
				if b.metricsEnabled() {
					b.pipelineStarted.Store(msg, time.Now())
				}
				select {
				case messages <- msg:
				case <-ctx.Done():
					b.recordUnsettledOutcome(msg, pipelineCancelledBeforeAdmission)
					draining = true
					go func() {
						defer drain.finish()
						b.drainWorkspaceMessages(source)
					}()
					return
				}
			}
		}
	}()
	return messages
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

	// Process message with runner
	if runner != nil {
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
	}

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
		routines := min(cfg.Routines, 1)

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
		var replyData *message.ReplyData
		var replyPreparationErr error
		if reply {
			data, err := msg.GetData()
			if err != nil {
				replyPreparationErr = fmt.Errorf("failed to get reply data: %w", err)
			} else {
				metadata, err := msg.GetAllMetadata()
				if err != nil {
					replyPreparationErr = fmt.Errorf("failed to get reply metadata: %w", err)
				} else {
					replyData = &message.ReplyData{Data: data, Metadata: metadata}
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

	// Close all runners
	for i, runnerItem := range b.runners {
		if runnerItem.Runner != nil {
			if err := closeWithRetry(runnerItem.Runner.Close, 3, time.Second); err != nil {
				closeErrors = append(closeErrors, fmt.Errorf("failed to close runner %d: %w", i, err))
			}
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
	if !b.metricsEnabled() || b.sourceDrain == nil {
		return nil
	}
	timeout := b.observer().ShutdownTimeout()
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

func min(a, b int) int {
	if a < 1 {
		return b
	}
	return a
}

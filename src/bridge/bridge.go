package bridge

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/destel/rill"
	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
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

// EventsBridge encapsulates the full events bridge lifecycle
type EventsBridge struct {
	cfg     *config.Config
	logger  *slog.Logger
	source  connectors.Source
	runners []RunnerItem
}

// HandleSuccess acknowledges a message successfully and logs at info level
func (b *EventsBridge) HandleSuccess(msg *message.RunnerMessage, operation string, logArgs ...any) {
	b.logger.Info(operation, logArgs...)
	if msg == nil {
		b.logger.Warn("cannot ack nil message in " + operation)
		return
	}
	if ackErr := msg.Ack(nil); ackErr != nil {
		b.logger.Error("failed to ack message after "+operation, "error", ackErr)
	}
}

// HandleError handles error cases with consistent logging and nak behavior
func (b *EventsBridge) HandleError(msg *message.RunnerMessage, err error, operation string, additionalFields ...any) {
	logArgs := append([]any{"error", err}, additionalFields...)
	b.logger.Error(operation, logArgs...)
	if msg == nil {
		b.logger.Warn("cannot nak nil message in " + operation)
		return
	}
	if nakErr := msg.Nak(); nakErr != nil {
		b.logger.Error("failed to nak message after "+operation, "error", nakErr)
	}
}

// HandleRunnerError is a rill-compatible version of HandleError that returns the message for pipeline processing
func (b *EventsBridge) HandleRunnerError(msg *message.RunnerMessage, err error, operation string, additionalFields ...any) (*message.RunnerMessage, bool, error) {
	b.HandleError(msg, err, operation, additionalFields...)
	return nil, false, nil
}

// NewEventsBridge creates a new EventsBridge instance and initializes all connectors
func NewEventsBridge(cfg *config.Config, logger *slog.Logger) (*EventsBridge, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config cannot be nil")
	}
	if logger == nil {
		return nil, fmt.Errorf("logger cannot be nil")
	}

	bridge := &EventsBridge{
		cfg:     cfg,
		logger:  logger,
		runners: make([]RunnerItem, len(cfg.Runners)),
	}

	if err := bridge.initializeRunnerExpressions(); err != nil {
		return nil, fmt.Errorf("runner expressions init: %w", err)
	}

	if err := bridge.initializeSource(); err != nil {
		return nil, fmt.Errorf("source init: %w", err)
	}

	if err := bridge.initializeRunners(); err != nil {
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
		b.logger.Warn("source settlement capabilities are unknown", "type", b.cfg.Source.Type)
		return
	}

	capabilities := provider.SettlementCapabilities()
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

	out := rill.FromChan(contextMessages(ctx, c), nil)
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

func contextMessages(ctx context.Context, source <-chan *message.RunnerMessage) <-chan *message.RunnerMessage {
	messages := make(chan *message.RunnerMessage)
	go func() {
		defer close(messages)
		for {
			select {
			case <-ctx.Done():
				go drainWorkspaceMessages(source)
				return
			case msg, ok := <-source:
				if !ok {
					return
				}
				select {
				case messages <- msg:
				case <-ctx.Done():
					if err := msg.CloseWorkspace(); err != nil {
						slog.Default().Warn("failed to close cancelled message workspace", "error", err)
					}
					go drainWorkspaceMessages(source)
					return
				}
			}
		}
	}()
	return messages
}

func drainWorkspaceMessages(source <-chan *message.RunnerMessage) {
	for msg := range source {
		if err := msg.CloseWorkspace(); err != nil {
			slog.Default().Warn("failed to close drained message workspace", "error", err)
		}
	}
}

// processRunnerMessage processes a single message with the given runner and evaluators
func (b *EventsBridge) processRunnerMessage(
	ctx context.Context,
	msg *message.RunnerMessage,
	runner connectors.Runner,
	cfg connectors.RunnerConfig,
	ifEval *expreval.ExprEvaluator,
	filterEval *expreval.ExprEvaluator,
) (*message.RunnerMessage, bool, error) {
	if err := ctx.Err(); err != nil {
		return b.HandleRunnerError(msg, err, "error processing message")
	}

	// Evaluate if condition
	if ifEval != nil {
		pass, err := ifEval.EvalMessage(msg)
		if err != nil {
			return b.HandleRunnerError(msg, err, "failed to evaluate ifExpr, skipping runner processing", "ifExpr", cfg.IfExpr)
		}
		if err := ctx.Err(); err != nil {
			return b.HandleRunnerError(msg, err, "error processing message")
		}
		if !pass {
			b.logger.Debug("ifExpr evaluated to false, skipping runner processing", "ifExpr", cfg.IfExpr)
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
				return b.HandleRunnerError(msg, err, "failed to prepare runner workspace")
			}
		}
		if err := runner.Process(ctx, message.NewRunnerInput(msg)); err != nil {
			return b.HandleRunnerError(msg, err, "error processing message")
		}
		if err := ctx.Err(); err != nil {
			return b.HandleRunnerError(msg, err, "error processing message")
		}
	}

	// Evaluate filter condition
	if filterEval != nil {
		pass, err := filterEval.EvalMessage(msg)
		if err != nil {
			return b.HandleRunnerError(msg, err, "failed to evaluate filterExpr, skipping message", "filterExpr", cfg.FilterExpr)
		}
		if err := ctx.Err(); err != nil {
			return b.HandleRunnerError(msg, err, "error processing message")
		}
		if !pass {
			b.HandleSuccess(msg, "message filtered out by filterExpr", "filterExpr", cfg.FilterExpr)
			return nil, false, nil
		}
	}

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

	for _, runnerItem := range b.runners {
		runner := runnerItem.Runner
		cfg := runnerItem.Config
		routines := min(cfg.Routines, 1)

		out = rill.OrderedFilterMap(out, routines, func(msg *message.RunnerMessage) (*message.RunnerMessage, bool, error) {
			return b.processRunnerMessage(ctx, msg, runner, cfg, runnerItem.IfEvaluator, runnerItem.FilterEvaluator)
		})
	}

	return out
}

// ackSource acknowledges messages back to the source
func (b *EventsBridge) ackSource(stream rill.Stream[*message.RunnerMessage]) error {
	return rill.ForEach(stream, 1, func(msg *message.RunnerMessage) error {
		if err := msg.AckSource(b.cfg.Source.Reply); err != nil {
			b.logger.Error("failed to ack message", "error", err, "reply", b.cfg.Source.Reply)
		}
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

	if len(closeErrors) > 0 {
		return fmt.Errorf("encountered %d close errors", len(closeErrors))
	}

	return nil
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

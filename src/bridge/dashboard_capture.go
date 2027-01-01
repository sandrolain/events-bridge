package bridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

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

const dashboardDockerRunnerType = "docker"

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

func (b *EventsBridge) prepareDashboardCapture(ctx context.Context, msg *message.RunnerMessage, index int, runnerType string, observer telemetry.Observer) (context.Context, *dashboard.Capture, *dashboard.SlogCapture, *dashboardExecution, time.Time, int) {
	var execution *dashboardExecution
	var capture *dashboard.Capture
	var slogCapture *dashboard.SlogCapture
	var started time.Time
	attempt := 0
	if b.dashboardStore != nil {
		ctx, capture, slogCapture, execution, started, attempt = b.configureDashboardRunnerCapture(ctx, msg, index, runnerType)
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

func (b *EventsBridge) configureDashboardRunnerCapture(ctx context.Context, msg *message.RunnerMessage, index int, runnerType string) (context.Context, *dashboard.Capture, *dashboard.SlogCapture, *dashboardExecution, time.Time, int) {
	if runnerConfig, ok := b.dashboardRunnerConfig(index); ok {
		captureOutput := runnerType == dashboardDockerRunnerType && dashboardCaptureEnabled(runnerConfig.Options)
		if captureOutput || runnerConfig.CaptureLogs {
			execution := b.findOrCreateDashboardExecution(ctx, msg)
			if execution != nil {
				return b.startDashboardRunnerCapture(ctx, index, runnerType, runnerConfig, captureOutput, execution)
			}
		}
	}
	return ctx, nil, nil, nil, time.Time{}, 0
}

func (b *EventsBridge) startDashboardRunnerCapture(ctx context.Context, index int, runnerType string, runnerConfig connectors.RunnerConfig, captureOutput bool, execution *dashboardExecution) (context.Context, *dashboard.Capture, *dashboard.SlogCapture, *dashboardExecution, time.Time, int) {
	execution.mu.Lock()
	execution.attempts[index]++
	attempt := execution.attempts[index]
	execution.mu.Unlock()
	started := time.Now().UTC()
	var capture *dashboard.Capture
	var slogCapture *dashboard.SlogCapture
	if captureOutput {
		capture = dashboard.NewCapture(b.dashboardStore, execution.runID)
		ctx = connectors.WithLogSink(ctx, captureLogSink{capture})
	}
	if runnerConfig.CaptureLogs {
		componentID := pipelineComponentID(b.pipelineName(), runnerLogComponentID(index, runnerType))
		slogCapture = dashboard.NewSlogCapture(b.dashboardStore, componentID, "runner", b.logger, b.pipelineName())
		logger := slogCapture.Logger().With("run_id", execution.runID, "job_id", componentID, "attempt", attempt)
		ctx = connectors.WithLogger(ctx, logger)
	}
	return ctx, capture, slogCapture, execution, started, attempt
}

func (b *EventsBridge) dashboardRunnerConfig(index int) (connectors.RunnerConfig, bool) {
	if b.cfg == nil || index < 0 {
		return connectors.RunnerConfig{}, false
	}
	if index < len(b.cfg.Runners) {
		return b.cfg.Runners[index], true
	}
	index -= len(b.cfg.Runners)
	if index >= len(b.afterReplyRunners) {
		return connectors.RunnerConfig{}, false
	}
	return b.afterReplyRunners[index].Config, true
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
	if err := b.dashboardStore.CreateRun(ctx, dashboard.Run{ID: runID, Pipeline: b.pipelineName(), StartedAt: time.Now().UTC(), RepositoryURL: dashboard.Redact(repositoryURL), Commit: commit, Stages: b.dashboardStages()}); err != nil {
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
	for index, runner := range b.afterReplyRunners {
		stages = append(stages, dashboard.Stage{Kind: "runner", Index: len(b.cfg.Runners) + index, Type: runner.Config.Type})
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
	for _, item := range b.afterReplyRunners {
		if item.Config.CaptureLogs || (item.Config.Type == "docker" && dashboardCaptureEnabled(item.Config.Options)) {
			return true
		}
	}
	return false
}

func sourceLogComponentID(sourceType string) string {
	return "source-" + sourceType + "-0"
}

func (b *EventsBridge) pipelineName() string {
	return b.pipeline
}

func runnerLogComponentID(index int, runnerType string) string {
	return fmt.Sprintf("runner-%d-%s", index, runnerType)
}

func pipelineComponentID(pipeline, componentID string) string {
	if pipeline == "" {
		return componentID
	}
	return pipeline + "/" + componentID
}

func dashboardCaptureEnabled(options map[string]any) bool {
	value, ok := options["captureOutput"].(bool)
	return ok && value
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
	components.server = dashboard.NewServer(components.store, components.localMetrics, cfg.AllowedHosts...)
	return nil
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

// captureLogSink adapts a dashboard capture to the runner log sink.
type captureLogSink struct{ capture *dashboard.Capture }

func (s captureLogSink) Writer(stream string) io.Writer { return s.capture.Writer(stream) }

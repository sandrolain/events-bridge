package bridge

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func (b *EventsBridge) startAfterReplyWorkers(base context.Context) {
	b.afterReplyOnce.Do(func() {
		b.afterReplyMu.Lock()
		defer b.afterReplyMu.Unlock()
		if b.afterReplyClosed {
			return
		}
		cfg := b.cfg.AfterReply
		queue := make(chan *message.RunnerMessage, cfg.QueueSize)
		workerCtx, cancel := context.WithCancel(context.WithoutCancel(base))
		done := make(chan struct{})
		b.afterReplyQueue = queue
		b.afterReplyCancel = cancel
		b.afterReplyDone = done
		var workers sync.WaitGroup
		for i := 0; i < cfg.Workers; i++ {
			workers.Add(1)
			go func() { defer workers.Done(); b.afterReplyWorker(workerCtx, queue) }()
		}
		go func() { workers.Wait(); close(done) }()
	})
}

func (b *EventsBridge) enqueueAfterReply(msg *message.RunnerMessage) {
	b.afterReplyMu.Lock()
	queued := false
	full := false
	if b.afterReplyQueue != nil && !b.afterReplyClosed {
		select {
		case b.afterReplyQueue <- msg:
			b.afterReplyDepth(1)
			queued = true
		default:
			full = true
		}
	}
	b.afterReplyMu.Unlock()
	if !queued {
		if full {
			b.logger.Warn("afterReply queue full; dropping job")
		}
		b.dropAfterReplyJob(msg, pipelineFailed)
	}
}

func (b *EventsBridge) afterReplyWorker(ctx context.Context, queue <-chan *message.RunnerMessage) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-queue:
			if !ok {
				return
			}
			b.afterReplyMu.Lock()
			b.afterReplyDepth(-1)
			b.afterReplyMu.Unlock()
			if ctx.Err() != nil {
				b.dropAfterReplyJob(msg, pipelineCancelled)
				continue
			}
			b.runAfterReplyJob(ctx, msg)
		}
	}
}

func (b *EventsBridge) dropAfterReplyJob(msg *message.RunnerMessage, outcome pipelineOutcome) {
	defer b.recoverAndReportPanic("discard afterReply job")
	defer func() { b.logWorkspaceCloseError(msg.CloseWorkspace(), "failed to close afterReply workspace") }()
	defer b.finishDashboardExecution(msg, string(outcome))
	b.afterReplyOutcome("dropped")
}

func (b *EventsBridge) runAfterReplyJob(base context.Context, msg *message.RunnerMessage) {
	defer b.recoverAndReportPanic("finish afterReply job")
	outcome := runnerSucceeded
	var panicErr error
	var span trace.Span
	defer func() { b.reportPanic(panicErr) }()
	defer func() {
		if value := recover(); value != nil {
			panicErr = b.panicError("afterReply job", value)
			outcome = runnerFailed
		}
		if ctxErr := base.Err(); ctxErr != nil && outcome == runnerSucceeded {
			outcome = runnerCancelled
		}
		b.afterReplyOutcome(string(outcome))
		if span != nil {
			span.SetAttributes(attribute.String("after_reply.outcome", string(outcome)))
			if outcome == runnerFailed || outcome == runnerCancelled {
				span.SetStatus(codes.Error, "after reply job did not complete successfully")
			}
			span.End()
		}
		var dashboardOutcome pipelineOutcome
		switch outcome {
		case runnerSucceeded:
			dashboardOutcome = pipelineCompleted
		case runnerFiltered:
			dashboardOutcome = pipelineFiltered
		case runnerFailed:
			dashboardOutcome = pipelineFailed
		case runnerCancelled:
			dashboardOutcome = pipelineCancelled
		}
		b.finishDashboardExecution(msg, string(dashboardOutcome))
	}()
	defer func() { b.logWorkspaceCloseError(msg.CloseWorkspace(), "failed to close afterReply workspace") }()
	if b.tracer != nil {
		base = trace.ContextWithSpanContext(base, trace.SpanContextFromContext(msg.TraceContext(context.Background())))
		base, span = b.tracer.Start(base, "after_reply")
	}
	ctx, cancel := context.WithTimeout(base, b.cfg.AfterReply.Timeout)
	defer cancel()
	if span != nil {
		msg.SetTraceContext(ctx)
	}
	for i, item := range b.afterReplyRunners {
		index := len(b.runners) + i
		_, keep, err := b.processRunnerMessageMode(ctx, msg, index, item.Runner, item.Config, item.IfEvaluator, item.FilterEvaluator, false)
		if err != nil {
			outcome = runnerFailed
			runnerResult := runnerFailed
			if isPanicError(err) {
				panicErr = err
			} else if ctx.Err() != nil {
				outcome = runnerCancelled
				runnerResult = runnerCancelled
			}
			b.recordRunnerOutcome(index, item.Config.Type, runnerResult)
			b.logger.Error("afterReply runner failed", "runner_type", item.Config.Type, "runner_index", index, "error", err)
			return
		}
		if !keep {
			outcome = runnerFiltered
			return
		}
	}
	if ctx.Err() != nil {
		outcome = runnerCancelled
	}
}

func (b *EventsBridge) drainAfterReply() {
	b.afterReplyDrainOnce.Do(func() {
		b.afterReplyMu.Lock()
		b.afterReplyClosed = true
		queue, cancel, done := b.afterReplyQueue, b.afterReplyCancel, b.afterReplyDone
		if queue != nil {
			close(queue)
		}
		b.afterReplyMu.Unlock()
		if queue == nil {
			return
		}
		defer cancel()
		timeout := b.cfg.AfterReply.DrainTimeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-done:
			return
		case <-timer.C:
			b.logger.Warn("afterReply drain timed out; cancelling jobs and discarding queued jobs")
			cancel()
		}
		// Give cancelled workers a bounded opportunity to leave Process before runners close.
		select {
		case <-done:
		case <-time.After(timeout):
			b.logger.Error("afterReply workers still running after cancellation")
		}
		discarded := 0
		for msg := range queue {
			discarded++
			b.afterReplyDepth(-1)
			b.dropAfterReplyJob(msg, pipelineCancelled)
		}
		b.logger.Warn("afterReply jobs discarded", "count", discarded)
	})
}

// checkAfterReplySupport rejects an afterReply stage on a source that cannot reply.
func (b *EventsBridge) checkAfterReplySupport() error {
	if b.cfg.AfterReply == nil || len(b.cfg.AfterReply.Runners) == 0 {
		return nil
	}
	if !b.settlementCapabilitiesKnown || !b.settlementCapabilities.Reply {
		return fmt.Errorf("afterReply requires source reply support")
	}
	return nil
}

func (b *EventsBridge) initializeAfterReply() error {
	if b.cfg.AfterReply == nil {
		return nil
	}
	for i, cfg := range b.cfg.AfterReply.Runners {
		index := len(b.runners) + i
		if cfg.Route != nil || cfg.Routines != 0 {
			return fmt.Errorf("afterReply runner %d cannot set route or routines", index)
		}
		if err := validator.New().Struct(cfg); err != nil {
			return fmt.Errorf("afterReply runner %d: %w", index, err)
		}
		item, err := newRunnerItem(index, cfg)
		if err != nil {
			return err
		}
		if item.Runner, err = b.loadRunner(index, cfg, "afterReply", i); err != nil {
			return err
		}
		b.afterReplyRunners = append(b.afterReplyRunners, item)
	}
	return nil
}

func (b *EventsBridge) afterReplyOutcome(outcome string) {
	if o, ok := b.metrics.(telemetry.AfterReplyObserver); ok {
		o.AfterReplyOutcome(outcome)
	}
}
func (b *EventsBridge) afterReplyDepth(delta int64) {
	defer b.recoverAndReportPanic("update afterReply queue depth")
	if o, ok := b.metrics.(telemetry.AfterReplyObserver); ok {
		o.AfterReplyQueueDepth(delta)
	}
}

package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const defaultPanicSettlementGrace = 5 * time.Second

// PanicError describes a recovered panic or a connector fault without disclosing its value or stack.
type PanicError struct{}

func (*PanicError) Error() string { return "panic or connector fault during event processing" }

type connectorFaultState struct {
	mu     sync.Mutex
	active bool
	first  error
	ctx    context.Context
	cancel context.CancelFunc
}

func (b *EventsBridge) startFaultHandling(ctx context.Context, cancel context.CancelFunc) func() error {
	state := &connectorFaultState{active: true, ctx: ctx, cancel: cancel}
	handler := func(error) {
		state.mu.Lock()
		if !state.active || state.ctx.Err() != nil {
			state.mu.Unlock()
			return
		}
		if state.first == nil {
			state.first = message.Permanent(&PanicError{})
		}
		// Run takes this lock before it returns, so a supervisor always sees the report of a recorded fault.
		b.reportPanic(&PanicError{})
		state.mu.Unlock()
		cancel()
	}
	set := func(connector any) {
		if aware, ok := connector.(connectors.FaultAware); ok {
			aware.SetFaultHandler(handler)
		}
	}
	set(b.source)
	for _, items := range [][]RunnerItem{b.runners, b.afterReplyRunners, b.onFailureRunners} {
		for _, item := range items {
			set(item.Runner)
		}
	}
	for _, service := range b.services {
		set(service)
	}
	return func() error {
		state.mu.Lock()
		state.active = false
		if state.cancel != nil {
			state.cancel()
		}
		first := state.first
		state.mu.Unlock()
		return first
	}
}

func (b *EventsBridge) ignoreConnectorFaults() {
	set := func(connector any) {
		if aware, ok := connector.(connectors.FaultAware); ok {
			aware.SetFaultHandler(func(error) {})
		}
	}
	set(b.source)
	for _, items := range [][]RunnerItem{b.runners, b.afterReplyRunners, b.onFailureRunners} {
		for _, item := range items {
			set(item.Runner)
		}
	}
	for _, service := range b.services {
		set(service)
	}
}

func (b *EventsBridge) panicError(operation string, value any) error {
	logPanic(b.logger, operation, value)
	return message.Permanent(&PanicError{})
}

func logPanic(logger *slog.Logger, operation string, value any) {
	fields := []any{"operation", operation, "panic_type", fmt.Sprintf("%T", value), "stack", string(debug.Stack())}
	if runtimeErr, ok := value.(runtime.Error); ok {
		fields = append(fields, "panic_message", runtimeErr.Error())
	}
	logger.Error("recovered panic", fields...)
}

func (b *EventsBridge) recoverAndReportPanic(operation string) {
	if value := recover(); value != nil {
		b.reportPanic(b.panicError(operation, value))
	}
}

func (b *EventsBridge) recoverOperationPanic(operation string, err *error) {
	if value := recover(); value != nil {
		*err = b.panicError(operation, value)
		b.reportPanic(*err)
	}
}

func isPanicError(err error) bool {
	var panicErr *PanicError
	return errors.As(err, &panicErr)
}

func (b *EventsBridge) reportPanic(err error) {
	var panicErr *PanicError
	if b.onPanic != nil && errors.As(err, &panicErr) {
		b.panicReportOnce.Do(func() { b.onPanic(panicErr) })
	}
}

func (b *EventsBridge) effectivePanicSettlementGrace() time.Duration {
	if b.panicSettlementGrace > 0 {
		return b.panicSettlementGrace
	}
	return defaultPanicSettlementGrace
}

// reportAfterSettlement reports as soon as settlement returns or its grace period expires.
func (b *EventsBridge) reportAfterSettlement(err error) func() {
	if b.onPanic == nil || !isPanicError(err) {
		return func() {}
	}
	timer := time.AfterFunc(b.effectivePanicSettlementGrace(), func() { b.reportPanic(err) })
	return func() {
		timer.Stop()
		b.reportPanic(err)
	}
}

// recoverSettlementPanic keeps a terminal operation from re-entering settlement in an outer recovery.
func (b *EventsBridge) recoverSettlementPanic(msg *message.RunnerMessage, operation string) {
	value := recover()
	if value == nil {
		return
	}
	err := b.panicError(operation, value)
	b.reportPanic(err)
	if msg == nil {
		return
	}
	defer b.recoverAndReportPanic("clean up panicking settlement")
	defer b.pipelineStarted.Delete(msg)
	defer func() { b.logWorkspaceCloseError(msg.CloseWorkspace(), "failed to close panicking message workspace") }()
	b.dedup.settle(msg, false)
	b.finishDashboardExecution(msg, string(pipelineFailed))
	b.finishPipelineTrace(msg, string(pipelineFailed), err)
}

func (b *EventsBridge) processRunnerAttempt(ctx context.Context, msg *message.RunnerMessage, runner connectors.Runner) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = b.panicError("runner process", value)
		}
	}()
	return runner.Process(ctx, message.NewRunnerInput(msg))
}

func (b *EventsBridge) settlePanic(ctx context.Context, msg *message.RunnerMessage, index int, runnerType string, err error) {
	defer b.reportAfterSettlement(err)()
	// Settlement is best effort if the source itself panics while handling the failure.
	defer func() {
		if value := recover(); value != nil {
			logPanic(b.logger, "settle panicking event", value)
		}
	}()
	const operation = "event processing panicked"
	if msg != nil && len(b.onFailureRunners) > 0 {
		b.handleFailedMessage(ctx, msg, index, runnerType, err, operation)
		return
	}
	b.HandleError(msg, err, operation)
}

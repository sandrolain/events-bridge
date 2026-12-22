package bridge

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"go.opentelemetry.io/otel/trace"
)

const (
	// failureClassPermanent and failureClassTransient are the values of eb.error.class.
	failureClassPermanent = "permanent"
	failureClassTransient = "transient"
	// failureErrorMaxBytes bounds eb.error.message; error text can carry payload fragments.
	failureErrorMaxBytes = 1024

	onFailureDelivered = "delivered"
	onFailureFailed    = "failed"
)

// failureDestinationEligible reports whether a runner failure goes to the onFailure destinations.
// Cancellation of the pipeline or of the message context keeps the plain NAK path. A runner
// timeout while both contexts are alive is an ordinary failure.
func (b *EventsBridge) failureDestinationEligible(ctx context.Context, msg *message.RunnerMessage) bool {
	return len(b.onFailureRunners) > 0 && msg != nil && ctx.Err() == nil && msg.ContextError() == nil
}

// handleFailedMessage publishes an eligible failure to the onFailure destinations, then settles the
// source. The source is ACKed only when every destination succeeded and it does not report reply
// support or has unknown capabilities; otherwise it is NAKed so a waiting caller still sees the error.
func (b *EventsBridge) handleFailedMessage(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, runnerType string, runErr error, operation string, additionalFields ...any) {
	logArgs := append([]any{"error", runErr}, additionalFields...)
	b.logger.Error(operation, logArgs...)

	destErr := b.routeToFailureDestinations(ctx, msg, runnerIndex, runnerType, runErr)
	if destErr != nil {
		b.logger.Error("failure destination failed; settling source as failed", "error", destErr)
	}
	outcome := onFailureDelivered
	if destErr != nil {
		outcome = onFailureFailed
	}
	b.onFailureOutcome(outcome)

	replyCapable := !b.settlementCapabilitiesKnown || b.settlementCapabilities.Reply
	if destErr == nil && !replyCapable {
		b.ackFailedMessage(msg)
		return
	}
	b.nakFailedMessage(msg)
}

// routeToFailureDestinations builds the failure record and runs the destinations on it.
func (b *EventsBridge) routeToFailureDestinations(ctx context.Context, msg *message.RunnerMessage, runnerIndex int, runnerType string, runErr error) error {
	text := ""
	if runErr != nil {
		text = runErr.Error()
	}
	record, err := message.NewFailureRecord(msg, map[string]string{
		"eb.error.runnerIndex": strconv.Itoa(runnerIndex),
		"eb.error.runnerType":  runnerType,
		"eb.error.class":       failureClass(runErr),
		"eb.error.message":     boundedFailureText(text),
		"eb.error.time":        time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		return fmt.Errorf("prepare failure record: %w", err)
	}
	// The record runs on the pipeline context, so shutdown reaches destination calls, and keeps the span.
	record.SetTraceContext(trace.ContextWithSpanContext(ctx, trace.SpanContextFromContext(msg.TraceContext(ctx))))
	return b.deliverToFailureDestinations(ctx, record)
}

// failureClass maps a runner error to eb.error.class. Only errors marked with message.Permanent
// are permanent; every other failure is transient.
func failureClass(err error) string {
	if message.IsPermanent(err) {
		return failureClassPermanent
	}
	return failureClassTransient
}

// deliverToFailureDestinations runs the destinations in order, stopping at the first failure. Calls
// are serialised; a caller waiting for its turn gives up when the pipeline context is done.
func (b *EventsBridge) deliverToFailureDestinations(ctx context.Context, record *message.RunnerMessage) error {
	gate := b.failureDestinationGate()
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("wait for failure destination: %w", ctx.Err())
	}
	defer func() { <-gate }()

	// The deadline starts once the gate is held and covers every destination and retry of this event.
	// callRunner takes its context from the record's stored trace context, so the deadline must be
	// stored there as well. A runner that ignores its context cannot be interrupted.
	deadline, cancel := context.WithTimeout(record.TraceContext(ctx), b.onFailureTimeout())
	defer cancel()
	record.SetTraceContext(deadline)
	ctx = deadline

	base := len(b.runners) + len(b.afterReplyRunners)
	for i, item := range b.onFailureRunners {
		index := base + i
		if err := b.callFailureDestination(ctx, record, index, item); err != nil {
			return fmt.Errorf("failure destination %d (%s): %w", index, item.Config.Type, err)
		}
	}
	return nil
}

// onFailureTimeout returns the configured failure delivery timeout, or the default when unset.
func (b *EventsBridge) onFailureTimeout() time.Duration {
	if b.cfg == nil {
		return config.DefaultOnFailureTimeout
	}
	return b.cfg.OnFailure.EffectiveTimeout()
}

// callFailureDestination runs one destination with its retry config. A destination that requires a
// workspace gets a fresh one, closed after the call. Destination errors never re-enter onFailure.
func (b *EventsBridge) callFailureDestination(ctx context.Context, record *message.RunnerMessage, index int, item RunnerItem) error {
	defer b.closeFailureWorkspace(record)
	if requirement, ok := item.Runner.(interface{ RequiresWorkspace() bool }); ok && requirement.RequiresWorkspace() {
		neutral := false
		if mode, ok := item.Runner.(interface{ RequiresNeutralWorkspace() bool }); ok {
			neutral = mode.RequiresNeutralWorkspace()
		}
		if err := b.prepareRunnerWorkspace(ctx, record, neutral); err != nil {
			b.recordRunnerOutcome(index, item.Config.Type, runnerFailed)
			return err
		}
	}
	err := b.callRunnerWithRetry(ctx, record, index, item.Config.Type, item.Runner, item.Config.Retry)
	if err != nil {
		b.recordRunnerOutcome(index, item.Config.Type, runnerFailed)
		return err
	}
	b.recordRunnerOutcome(index, item.Config.Type, runnerSucceeded)
	return nil
}

// closeFailureWorkspace closes the workspace of one destination call and detaches it, so the next
// destination gets its own. The record's own close is a one-shot and cannot be reused here.
func (b *EventsBridge) closeFailureWorkspace(record *message.RunnerMessage) {
	w := record.GetWorkspace()
	if w == nil {
		return
	}
	record.SetWorkspace(nil)
	if err := w.Close(); err != nil {
		b.logger.Error("failed to close failure destination workspace", "error", err)
	}
}

// failureDestinationGate is a one-slot semaphore serialising destination calls. A channel, unlike a
// mutex, can be waited on together with the pipeline context.
func (b *EventsBridge) failureDestinationGate() chan struct{} {
	b.failureGateOnce.Do(func() { b.failureGate = make(chan struct{}, 1) })
	return b.failureGate
}

func (b *EventsBridge) ackFailedMessage(msg *message.RunnerMessage) {
	ackErr := msg.GetOriginal().Ack(nil)
	cleanupErr := msg.CloseWorkspace()
	b.logWorkspaceCloseError(cleanupErr, "failed to close message workspace after failure ack")
	result := settlementSucceeded
	if ackErr != nil {
		result = settlementFailed
		b.logger.Error("failed to ack message after failure delivery", "error", ackErr)
	}
	b.recordSettlementOutcome(msg, pipelineFailed, settlementAck, false, result, ackErr, nil, cleanupErr)
}

func (b *EventsBridge) nakFailedMessage(msg *message.RunnerMessage) {
	nakErr := msg.GetOriginal().Nak()
	cleanupErr := msg.CloseWorkspace()
	b.logWorkspaceCloseError(cleanupErr, "failed to close message workspace after nak")
	result := settlementSucceeded
	if nakErr != nil {
		result = settlementFailed
		b.logger.Error("failed to nak message after failure delivery", "error", nakErr)
	}
	b.recordSettlementOutcome(msg, pipelineFailed, settlementNak, false, result, nakErr, nil, cleanupErr)
}

func (b *EventsBridge) onFailureOutcome(outcome string) {
	if o, ok := b.observer().(telemetry.OnFailureObserver); ok {
		o.OnFailureOutcome(outcome)
	}
}

// boundedFailureText makes error text valid UTF-8 and cuts it to failureErrorMaxBytes at a rune
// boundary.
func boundedFailureText(text string) string {
	text = strings.ToValidUTF8(text, "\uFFFD")
	if len(text) <= failureErrorMaxBytes {
		return text
	}
	cut := failureErrorMaxBytes
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}

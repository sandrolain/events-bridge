package bridge

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func openInternalBroker(t *testing.T) *broker.Broker {
	t.Helper()
	value, err := broker.Open(context.Background(), broker.Options{
		Path: filepath.Join(t.TempDir(), "events.db"),
		Subscriptions: []broker.Subscription{
			{Pipeline: "producer", Topic: "input"},
			{Pipeline: "consumer", Topic: "events", MaxDeliveries: 2, RetryDelay: 5 * time.Millisecond},
			{Pipeline: "observer", Topic: "output"},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, value.Close()) })
	return value
}

func TestInternalTraceParentAndReceivedLogIDsAreTrusted(t *testing.T) {
	value := openInternalBroker(t)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())), sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx := connectors.WithLogger(context.Background(), logger)
	emitCtx, emitSpan := provider.Tracer("test").Start(ctx, "emit")
	runner := &emitRunner{bridge: newEmitBridge(value, "http"), options: &config.EmitOptions{Topic: "events"}}
	require.NoError(t, runner.Process(emitCtx, message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), nil)))))
	emitSpan.End()

	b := newEmitBridge(value, internalSourceType)
	b.pipeline = "consumer"
	b.tracer = provider.Tracer("test")
	b.tracePropagator = propagation.TraceContext{}
	b.cfg.Source.TrustTraceContext = false
	b.cfg.Source.Options = map[string]any{"topic": "events"}
	source, err := b.newInternalSource()
	require.NoError(t, err)
	messages, err := source.Produce(ctx, 1)
	require.NoError(t, err)
	msg := <-messages
	carrier := msg.GetOriginal().(message.TraceContextProvider).W3CTraceContext()
	require.NotEmpty(t, carrier)
	_ = b.admissionContext(ctx, msg)
	debugCtx := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(carrier))
	_, consumerSpan := provider.Tracer("test").Start(debugCtx, "pipeline")
	consumerSpan.End()
	require.NoError(t, source.Close())
	require.Contains(t, output.String(), "event received")
	require.Contains(t, output.String(), "event_id=")
	require.Contains(t, output.String(), "parent_id=")
	require.Contains(t, output.String(), "root_id=")
	require.Contains(t, output.String(), "attempt=1")
	require.NotContains(t, output.String(), "payload")
	ended := recorder.Ended()
	for _, span := range ended {
		if span.Name() == "pipeline" {
			require.Equal(t, emitSpan.SpanContext().TraceID(), span.SpanContext().TraceID())
			require.Equal(t, emitSpan.SpanContext().SpanID(), span.Parent().SpanID())
			return
		}
	}
	t.Fatalf("consumer pipeline span was not exported: %v", ended)
}

func internalConfig(topic string) *config.Config {
	return &config.Config{Source: connectors.SourceConfig{
		Type: internalSourceType, Buffer: 1, Options: map[string]any{"topic": topic},
	}}
}

func newInternalTestBridge(t *testing.T, value *broker.Broker, pipeline string, cfg *config.Config) *EventsBridge {
	t.Helper()
	b, err := newEventsBridge(cfg, newTestLogger(), &observabilityComponents{}, nil, false,
		withBroker(value), func(b *EventsBridge) { b.pipeline = pipeline })
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	return b
}

type internalTestSource struct {
	messages <-chan *message.RunnerMessage
}

func (s internalTestSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	return s.messages, nil
}
func (internalTestSource) Close() error   { return nil }
func (internalTestSource) StableEventID() {}

func emitInternalEvents(t *testing.T, ctx context.Context, value *broker.Broker, ids ...string) {
	t.Helper()
	cfg := internalConfig("input")
	cfg.Runners = []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": "events"}}}
	producer := newInternalTestBridge(t, value, "producer", cfg)
	// Replace the bootstrap source with a finite source to run the real emit pipeline.
	require.NoError(t, producer.source.Close())
	input := make(chan *message.RunnerMessage, len(ids))
	for _, id := range ids {
		adapter := testutil.NewAdapter([]byte("payload"), map[string]string{"custom": "value"})
		adapter.ID = []byte(id)
		input <- message.NewRunnerMessage(adapter)
	}
	close(input)
	producer.source = internalTestSource{messages: input}
	require.NoError(t, producer.Run(ctx))
}

func internalTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func receiveInternalMessage(t *testing.T, ctx context.Context, out <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case msg, ok := <-out:
		require.True(t, ok, "source closed before delivery")
		return msg
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}

func awaitInternalOutputClosed(t *testing.T, ctx context.Context, out <-chan *message.RunnerMessage) {
	t.Helper()
	for {
		select {
		case _, ok := <-out:
			if !ok {
				return
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestInternalSourceRequiresBroker(t *testing.T) {
	_, err := newEventsBridge(internalConfig("events"), newTestLogger(), &observabilityComponents{}, nil, false)
	require.ErrorContains(t, err, "internal source requires a broker")
}

func TestInternalDeliveryAndAck(t *testing.T) {
	ctx := internalTestContext(t)
	value := openInternalBroker(t)
	b := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
	require.Equal(t, connectors.SettlementCapabilities{Ack: true, Nak: true}, b.settlementCapabilities)

	emitInternalEvents(t, ctx, value, "parent")
	out, err := b.source.Produce(ctx, 3)
	require.NoError(t, err)
	require.Equal(t, 3, cap(out))
	msg := receiveInternalMessage(t, ctx, out)
	data, err := msg.GetData()
	require.NoError(t, err)
	require.Equal(t, []byte("payload"), data)
	md, err := msg.GetSourceMetadata()
	require.NoError(t, err)
	require.Equal(t, "value", md["custom"])
	require.Equal(t, "parent", md["eb.event.parentId"])
	require.NotEmpty(t, msg.GetID())
	require.Equal(t, md["eb.event.id"], string(msg.GetID()))
	require.NoError(t, msg.Ack(nil))
	require.NoError(t, msg.Ack(nil))
	require.NoError(t, msg.Nak())
	require.Empty(t, value.Stats().Queues["consumer/events"])
}

func TestInternalRetryAndDead(t *testing.T) {
	value := openInternalBroker(t)
	b := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
	ctx := internalTestContext(t)
	emitInternalEvents(t, ctx, value, "parent")
	var logs bytes.Buffer
	ctx = connectors.WithLogger(ctx, slog.New(slog.NewJSONHandler(&logs, nil)))
	out, err := b.source.Produce(ctx, 1)
	require.NoError(t, err)

	first := receiveInternalMessage(t, ctx, out)
	require.Equal(t, 1, first.GetOriginal().(*internalMessage).delivery.Attempt)
	require.NoError(t, first.Nak())
	require.NoError(t, first.Nak())
	second := receiveInternalMessage(t, ctx, out)
	require.Equal(t, first.GetID(), second.GetID())
	require.Equal(t, 2, second.GetOriginal().(*internalMessage).delivery.Attempt)
	require.NoError(t, second.Nak())
	require.NoError(t, second.Nak())
	require.NoError(t, second.Ack(nil))
	require.NoError(t, b.source.Close())
	require.Equal(t, broker.QueueStats{Dead: 1}, value.Stats().Queues["consumer/events"])
	require.Equal(t, 1, strings.Count(logs.String(), "internal event moved to dead queue"))
	require.Contains(t, logs.String(), `"event_id":"`+string(first.GetID())+`"`)
	require.Contains(t, logs.String(), `"parent_id":"parent"`)
	require.Contains(t, logs.String(), `"root_id":"parent"`)
}

func runInternalTestBridge(t *testing.T, b *EventsBridge) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Error("bridge did not stop")
		}
	})
}

func TestInternalFilteredEventsAreAcknowledged(t *testing.T) {
	ctx := internalTestContext(t)
	value := openInternalBroker(t)
	emitInternalEvents(t, ctx, value, "filtered")
	cfg := internalConfig("events")
	cfg.Runners = []connectors.RunnerConfig{
		{Type: "emit", Options: map[string]any{"topic": "output"}, FilterExpr: "1 == 2"},
		{Type: "emit", Options: map[string]any{"topic": "output"}},
	}
	b := newInternalTestBridge(t, value, "consumer", cfg)
	runInternalTestBridge(t, b)
	require.Eventually(t, func() bool {
		stats := value.Stats().Queues
		return stats["consumer/events"] == (broker.QueueStats{}) && stats["observer/output"].Pending == 1
	}, time.Second, time.Millisecond)
}

func TestInternalDeduplicationAcknowledgesDuplicate(t *testing.T) {
	ctx := internalTestContext(t)
	value := openInternalBroker(t)
	cfg := internalConfig("events")
	cfg.Deduplication = &config.DeduplicationConfig{}
	cfg.Runners = []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": "output"}}}
	b := newInternalTestBridge(t, value, "consumer", cfg)
	runInternalTestBridge(t, b)
	for range 2 {
		emitInternalEvents(t, ctx, value, "same-parent")
		require.Eventually(t, func() bool {
			return value.Stats().Queues["consumer/events"] == (broker.QueueStats{})
		}, time.Second, time.Millisecond)
	}
	require.Equal(t, broker.QueueStats{Pending: 1}, value.Stats().Queues["observer/output"])
}

func TestInternalCloseReleasesOutstandingClaims(t *testing.T) {
	ctx := internalTestContext(t)
	value := openInternalBroker(t)
	emitInternalEvents(t, ctx, value, "a", "b", "c", "d")
	b := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
	out, err := b.source.Produce(ctx, 1)
	require.NoError(t, err)
	inFlight := receiveInternalMessage(t, ctx, out)
	require.NotEmpty(t, inFlight.GetID())
	require.Eventually(t, func() bool { return len(out) == 1 }, time.Second, time.Millisecond)
	require.NoError(t, b.source.Close())
	require.NoError(t, b.source.Close())
	awaitInternalOutputClosed(t, ctx, out)

	consumer, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	defer func() { require.NoError(t, consumer.Close()) }()
	parents := make([]string, 0, 4)
	for range 4 {
		del, err := consumer.Receive(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, del.Attempt)
		envelope, err := decodeEventEnvelope(del.Body)
		require.NoError(t, err)
		parents = append(parents, envelope.Metadata["eb.event.parentId"])
		require.NoError(t, del.Ack(ctx))
	}
	require.ElementsMatch(t, []string{"a", "b", "c", "d"}, parents)
	require.Empty(t, value.Stats().Queues["consumer/events"])
}

func TestInternalSourceRejectsMalformedEnvelopeAndCarriesTrace(t *testing.T) {
	ctx := internalTestContext(t)
	value := openInternalBroker(t)
	b := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
	require.NoError(t, value.Publish(ctx, "events", []byte{0xff}, 0))
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	headers := message.W3CTraceHeaders(trace.ContextWithSpanContext(ctx, sc))
	body, err := encodeEventEnvelope(eventEnvelope{
		Metadata: map[string]string{"eb.event.id": "valid"}, Trace: headers,
	})
	require.NoError(t, err)
	require.NoError(t, value.Publish(ctx, "events", body, 0))
	out, err := b.source.Produce(ctx, 0)
	require.NoError(t, err)
	msg := receiveInternalMessage(t, ctx, out)
	require.Equal(t, "valid", string(msg.GetID()))
	require.Equal(t, headers, msg.GetOriginal().(message.TraceContextProvider).W3CTraceContext())
	require.NoError(t, msg.Ack(nil))
	require.Eventually(t, func() bool {
		return value.Stats().Queues["consumer/events"] == (broker.QueueStats{Dead: 1})
	}, time.Second, time.Millisecond)
}

func TestInternalProductionStopsOnCancellationOrClosedConsumer(t *testing.T) {
	for _, stop := range []string{"cancel", "consumer close"} {
		t.Run(stop, func(t *testing.T) {
			ctx := internalTestContext(t)
			value := openInternalBroker(t)
			b := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			out, err := b.source.Produce(runCtx, 0)
			require.NoError(t, err)
			if stop == "cancel" {
				cancel()
			} else {
				require.NoError(t, b.source.(*internalSource).consumer.Close())
			}
			awaitInternalOutputClosed(t, ctx, out)
		})
	}
}

func TestInternalNakWhileStoppingDoesNotCountAttempt(t *testing.T) {
	ctx := internalTestContext(t)
	value := openInternalBroker(t)
	emitInternalEvents(t, ctx, value, "a")
	b := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
	produceCtx, stop := context.WithCancel(ctx)
	out, err := b.source.Produce(produceCtx, 0)
	require.NoError(t, err)
	msg := receiveInternalMessage(t, ctx, out)

	metadata, err := msg.GetSourceMetadata()
	require.NoError(t, err)
	metadata["eb.event.rootId"] = "altered"
	unchanged, err := msg.GetSourceMetadata()
	require.NoError(t, err)
	require.Equal(t, "a", unchanged["eb.event.rootId"])

	stop()
	require.NoError(t, msg.Nak())
	require.NoError(t, b.source.Close())

	consumer, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	defer func() { require.NoError(t, consumer.Close()) }()
	delivery, err := consumer.Receive(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, delivery.Attempt)
	require.NoError(t, delivery.Ack(ctx))
}

func TestRetrySettle(t *testing.T) {
	failure := errors.New("commit failed")
	tests := []struct {
		name      string
		results   []error
		wantCalls int
		wantErr   error
	}{
		{"success", []error{nil}, 1, nil},
		{"recovers", []error{failure, nil}, 2, nil},
		{"already settled", []error{broker.ErrDeliverySettled}, 1, nil},
		{"closed", []error{broker.ErrClosed}, 1, broker.ErrClosed},
		{"gives up", []error{failure, failure, failure}, 3, failure},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			err := retrySettle(nil, func() error {
				calls++
				return test.results[calls-1]
			})
			require.ErrorIs(t, err, test.wantErr)
			require.Equal(t, test.wantCalls, calls)
		})
	}
}

func TestEnvelopeKeepsNonUTF8Metadata(t *testing.T) {
	body, err := encodeEventEnvelope(eventEnvelope{Metadata: map[string]string{"binary": "a\xffb"}})
	require.NoError(t, err)
	envelope, err := decodeEventEnvelope(body)
	require.NoError(t, err)
	require.Equal(t, "a\xffb", envelope.Metadata["binary"])
}

// blockingHandler holds every "event received" record until release is closed.
type blockingHandler struct {
	slog.Handler
	blocked, release chan struct{}
}

func (h blockingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h blockingHandler) Handle(_ context.Context, record slog.Record) error {
	if record.Message == "event received" {
		close(h.blocked)
		<-h.release
	}
	return nil
}

func TestInternalSourceCloseDoesNotWaitForABlockedLog(t *testing.T) {
	value := openInternalBroker(t)
	ctx := internalTestContext(t)
	consumer := newInternalTestBridge(t, value, "consumer", internalConfig("events"))
	source, ok := consumer.source.(*internalSource)
	require.True(t, ok)
	source.stopTimeout = 50 * time.Millisecond
	emitInternalEvents(t, ctx, value, "blocked")

	handler := blockingHandler{Handler: slog.Default().Handler(), blocked: make(chan struct{}), release: make(chan struct{})}
	defer close(handler.release)
	_, err := source.Produce(connectors.WithLogger(ctx, slog.New(handler)), 1)
	require.NoError(t, err)
	select {
	case <-handler.blocked:
	case <-ctx.Done():
		t.Fatal("producer did not reach the log")
	}

	closed := make(chan error, 1)
	go func() { closed <- source.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for the blocked producer")
	}

	replacement, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	delivery, err := replacement.Receive(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, delivery.Attempt)
	require.NoError(t, replacement.Close())
}

func TestSupervisorCloseWithinReturnsOnAStalledClose(t *testing.T) {
	supervisor := &Supervisor{closeTimeout: 20 * time.Millisecond}
	release := make(chan struct{})
	defer close(release)

	err := supervisor.closeWithin(func() error {
		<-release
		return nil
	})

	require.ErrorContains(t, err, "did not finish")
}

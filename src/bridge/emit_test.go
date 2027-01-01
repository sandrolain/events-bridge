package bridge

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"
)

type emitStableSource struct{}

func (emitStableSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	return nil, nil
}
func (emitStableSource) Close() error   { return nil }
func (emitStableSource) StableEventID() {}

type emitUnstableSource struct{}

func (emitUnstableSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	return nil, nil
}
func (emitUnstableSource) Close() error { return nil }

type emitCredentialMessage struct{ *testutil.Adapter }

func (m *emitCredentialMessage) SensitiveMetadataKeys() []string { return []string{"X-API-Key"} }

func openEmitBroker(t *testing.T, maxPending int) *broker.Broker {
	t.Helper()
	value, err := broker.Open(context.Background(), broker.Options{
		Path: filepath.Join(t.TempDir(), "events.db"), MaxPending: maxPending,
		Subscriptions: []broker.Subscription{{Pipeline: "consumer", Topic: "events"}},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, value.Close()) })
	return value
}

func TestWithBrokerInjectsBroker(t *testing.T) {
	value := openEmitBroker(t, 1)
	b := &EventsBridge{}
	withBroker(value)(b)
	require.Same(t, value, b.broker)
}

func newEmitBridge(value *broker.Broker, sourceType string) *EventsBridge {
	return &EventsBridge{
		broker: value, source: emitStableSource{}, pipeline: "producer", logger: slog.Default(),
		cfg: &config.Config{Source: connectors.SourceConfig{Type: sourceType}},
	}
}

func TestEmitPublishesEnvelopeWithoutChangingMessage(t *testing.T) {
	value := openEmitBroker(t, 10)
	consumer, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	defer consumer.Close()
	adapter := testutil.NewAdapter([]byte("original"), map[string]string{
		"keep": "value", "Authorization": "secret", "x-api-key": "secret2",
		"http.method": "POST", "reply.status": "201", "eb.event.rootId": "spoof",
	})
	msg := message.NewRunnerMessage(&emitCredentialMessage{Adapter: adapter})
	msg.SetData([]byte("derived"))
	msg.AddMetadata("new", "metadata")
	runner := &emitRunner{bridge: newEmitBridge(value, "http"), options: &config.EmitOptions{Topic: "events", EventType: "changed"}, stage: "runners", index: 2}
	traceID, err := oteltrace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	require.NoError(t, err)
	spanID, err := oteltrace.SpanIDFromHex("0102030405060708")
	require.NoError(t, err)
	ctx := oteltrace.ContextWithSpanContext(context.Background(), oteltrace.NewSpanContext(oteltrace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: oteltrace.FlagsSampled}))
	require.NoError(t, runner.Process(ctx, message.NewRunnerInput(msg)))
	delivery, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	envelope, err := decodeEventEnvelope(delivery.Body)
	require.NoError(t, err)
	require.Equal(t, []byte("derived"), envelope.Data)
	require.Equal(t, "value", envelope.Metadata["keep"])
	require.Equal(t, "metadata", envelope.Metadata["new"])
	for _, key := range []string{"Authorization", "x-api-key", "http.method", "reply.status"} {
		require.NotContains(t, envelope.Metadata, key)
	}
	require.Equal(t, "producer", envelope.Metadata["eb.event.source"])
	require.Equal(t, "test-id", envelope.Metadata["eb.event.parentId"])
	require.Equal(t, "test-id", envelope.Metadata["eb.event.rootId"])
	require.Equal(t, "1", envelope.Metadata["eb.event.depth"])
	require.Equal(t, "changed", envelope.Metadata["eb.event.type"])
	require.Equal(t, "events", envelope.Metadata["eb.event.topic"])
	require.NotEmpty(t, envelope.Metadata["eb.event.id"])
	require.Equal(t, traceID.String(), strings.Split(envelope.Trace["traceparent"], "-")[1])
	require.Equal(t, []byte("original"), adapter.Data)
	require.NotContains(t, adapter.Metadata, "new")
}

func TestEmitDelay(t *testing.T) {
	value := openEmitBroker(t, 1)
	consumer, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	defer consumer.Close()
	runner := &emitRunner{
		bridge:  newEmitBridge(value, "http"),
		options: &config.EmitOptions{Topic: "events", Delay: 180 * time.Millisecond},
	}
	input := message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("delayed"), nil)))
	require.NoError(t, runner.Process(context.Background(), input))
	short, cancel := context.WithTimeout(context.Background(), 70*time.Millisecond)
	defer cancel()
	_, err = consumer.Receive(short)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	delivery, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, delivery.Attempt)
	envelope, err := decodeEventEnvelope(delivery.Body)
	require.NoError(t, err)
	require.Equal(t, []byte("delayed"), envelope.Data)
}

func TestEmitRecordsStoredAndFailedAndLogsEventIDs(t *testing.T) {
	value := openEmitBroker(t, 1)
	local, err := telemetry.NewLocalMetrics(time.Second, 5*time.Millisecond)
	require.NoError(t, err)
	defer local.Shutdown()
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}))
	b := newEmitBridge(value, "http")
	b.metrics = local
	runner := &emitRunner{bridge: b, options: &config.EmitOptions{Topic: "events"}, captureLogs: true}
	ctx := connectors.WithLogger(context.Background(), logger)
	input := message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("body"), nil)))
	require.NoError(t, runner.Process(ctx, input))
	require.Error(t, runner.Process(ctx, input))
	// Each sample holds the counts of one interval, so the outcomes are summed.
	require.Eventually(t, func() bool {
		totals := map[string]int64{}
		for _, sample := range local.Snapshot().Samples {
			for outcome, count := range sample.EventEmits {
				totals[outcome] += count
			}
		}
		return totals["stored"] == 1 && totals["failed"] == 1
	}, time.Second, 5*time.Millisecond)
	require.Contains(t, output.String(), "event emitted")
	require.Contains(t, output.String(), "event_id=")
	require.Contains(t, output.String(), "parent_id=")
	require.Contains(t, output.String(), "root_id=")
	require.Contains(t, output.String(), "topic=events")
	require.NotContains(t, output.String(), "body")
}

func TestEmitIDStableAndRandomFallbacks(t *testing.T) {
	stable, err := deriveEventID("p", "pipeline", "runners", 1, "topic", true)
	require.NoError(t, err)
	repeated, err := deriveEventID("p", "pipeline", "runners", 1, "topic", true)
	require.NoError(t, err)
	require.Equal(t, stable, repeated)
	first, err := deriveEventID("p", "pipeline", "runners", 1, "topic", false)
	require.NoError(t, err)
	second, err := deriveEventID("p", "pipeline", "runners", 1, "topic", false)
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	left, err := deriveEventID("ab", "c", "runners", 1, "topic", true)
	require.NoError(t, err)
	right, err := deriveEventID("a", "bc", "runners", 1, "topic", true)
	require.NoError(t, err)
	require.NotEqual(t, left, right)
}

func TestEmitFallsBackToRandomIDForUnstableAndMissingIDs(t *testing.T) {
	unstable := message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("data"), nil)))
	first, _, err := buildEventEnvelope(unstable, emitUnstableSource{}, "cli", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	second, _, err := buildEventEnvelope(unstable, emitUnstableSource{}, "cli", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	require.NotEqual(t, first.Metadata["eb.event.id"], second.Metadata["eb.event.id"])

	emptyAdapter := testutil.NewAdapter([]byte("data"), nil)
	emptyAdapter.ID = nil
	empty := message.NewRunnerInput(message.NewRunnerMessage(emptyAdapter))
	first, _, err = buildEventEnvelope(empty, emitStableSource{}, "nats", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	second, _, err = buildEventEnvelope(empty, emitStableSource{}, "nats", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	require.NotEqual(t, first.Metadata["eb.event.id"], second.Metadata["eb.event.id"])

	mongoAdapter := testutil.NewAdapter([]byte("data"), nil)
	mongoAdapter.ID = []byte(mongoFallbackID)
	mongo := message.NewRunnerInput(message.NewRunnerMessage(mongoAdapter))
	first, _, err = buildEventEnvelope(mongo, emitStableSource{}, "mongodb", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	second, _, err = buildEventEnvelope(mongo, emitStableSource{}, "mongodb", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	require.NotEqual(t, first.Metadata["eb.event.id"], second.Metadata["eb.event.id"])

	binaryAdapter := testutil.NewAdapter([]byte("data"), nil)
	binaryAdapter.ID = []byte{0xff, 0x00}
	binaryInput := message.NewRunnerInput(message.NewRunnerMessage(binaryAdapter))
	envelope, _, err := buildEventEnvelope(binaryInput, emitStableSource{}, "http", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	require.Equal(t, "ff00", envelope.Metadata["eb.event.parentId"])
}

func TestEmitInternalLineageUsesSourceMetadata(t *testing.T) {
	adapter := testutil.NewAdapter([]byte("data"), map[string]string{
		"eb.event.rootId": "trusted-root", "eb.event.depth": "4",
	})
	msg := message.NewRunnerMessage(adapter)
	msg.AddMetadata("eb.event.rootId", "spoofed-root")
	msg.AddMetadata("eb.event.depth", "500")
	envelope, _, err := buildEventEnvelope(message.NewRunnerInput(msg), emitStableSource{}, "internal", "child", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	require.Equal(t, "trusted-root", envelope.Metadata["eb.event.rootId"])
	require.Equal(t, "5", envelope.Metadata["eb.event.depth"])
}

func TestEmitFullQueueFailureAndContinuePolicy(t *testing.T) {
	value := openEmitBroker(t, 1)
	runner := &emitRunner{bridge: newEmitBridge(value, "http"), options: &config.EmitOptions{Topic: "events"}, stage: "runners"}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("data"), nil))
	require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
	err := runner.Process(context.Background(), message.NewRunnerInput(msg))
	require.ErrorIs(t, err, broker.ErrQueueFull)

	b := runner.bridge
	b.runners = []RunnerItem{{Runner: runner, Config: connectors.RunnerConfig{Type: "emit", OnError: "continue"}}}
	_, keep, err := b.processRunnerMessageMode(context.Background(), msg, 0, runner, b.runners[0].Config, nil, nil, false)
	require.NoError(t, err)
	require.True(t, keep)
}

func TestEmitIfExprSkipsRunner(t *testing.T) {
	value := openEmitBroker(t, 10)
	b := newEmitBridge(value, "http")
	runner, err := b.loadRunner(0, connectors.RunnerConfig{Type: "emit", Options: map[string]any{"topic": "events"}}, "runners", 0)
	require.NoError(t, err)
	item, err := newRunnerItem(0, connectors.RunnerConfig{Type: "emit", IfExpr: "1 == 2"})
	require.NoError(t, err)
	_, keep, err := b.processRunnerMessageMode(context.Background(), message.NewRunnerMessage(testutil.NewAdapter([]byte("data"), nil)), 0, runner, item.Config, item.IfEvaluator, nil, false)
	require.NoError(t, err)
	require.True(t, keep)
	consumer, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = consumer.Receive(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestEmitLoadsInAfterReplyAndOnFailure(t *testing.T) {
	value := openEmitBroker(t, 10)
	cfg := &config.Config{
		Source:     connectors.SourceConfig{Type: "http", Reply: true},
		Runners:    []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": "events"}}},
		AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": "events"}}}},
		OnFailure:  &config.OnFailureConfig{Runners: []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": "events"}}}},
	}
	b := &EventsBridge{cfg: cfg, logger: newTestLogger(), broker: value, source: emitStableSource{}, pipeline: "producer"}
	b.runners = make([]RunnerItem, len(cfg.Runners))
	require.NoError(t, b.initializeRunnerExpressions())
	require.NoError(t, b.initializeRunners())
	require.NoError(t, b.initializeAfterReply())
	require.NoError(t, b.initializeOnFailure())
	require.Equal(t, "runners", b.runners[0].Runner.(*emitRunner).stage)
	require.Equal(t, "afterReply", b.afterReplyRunners[0].Runner.(*emitRunner).stage)
	require.Equal(t, "onFailure", b.onFailureRunners[0].Runner.(*emitRunner).stage)
	consumer, err := value.Consumer("consumer", "events")
	require.NoError(t, err)
	defer consumer.Close()
	msg := message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("data"), nil)))
	for _, runner := range []connectors.Runner{b.afterReplyRunners[0].Runner, b.onFailureRunners[0].Runner} {
		require.NoError(t, runner.Process(context.Background(), msg))
	}
	first, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	second, err := consumer.Receive(context.Background())
	require.NoError(t, err)
	firstEnvelope, err := decodeEventEnvelope(first.Body)
	require.NoError(t, err)
	secondEnvelope, err := decodeEventEnvelope(second.Body)
	require.NoError(t, err)
	require.NotEqual(t, firstEnvelope.Metadata["eb.event.id"], secondEnvelope.Metadata["eb.event.id"])
}

func TestEmitWithoutBrokerFailsAtStartup(t *testing.T) {
	b := &EventsBridge{logger: newTestLogger()}
	_, err := b.loadRunner(0, connectors.RunnerConfig{Type: "emit"}, "runners", 0)
	require.ErrorContains(t, err, "emit runner requires a broker")
}

func TestEmitEnvelopeMetadataSelectionAndLimits(t *testing.T) {
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("data"), map[string]string{"keep": "yes", "drop": "no"}))
	envelope, _, err := buildEventEnvelope(message.NewRunnerInput(msg), emitStableSource{}, "http", "p", "runners", 0, "events", "events", []string{"keep"}, nil, time.Time{})
	require.NoError(t, err)
	require.Equal(t, "yes", envelope.Metadata["keep"])
	require.NotContains(t, envelope.Metadata, "drop")

	msg.SetData(make([]byte, 10<<20+1))
	_, _, err = buildEventEnvelope(message.NewRunnerInput(msg), emitStableSource{}, "http", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.ErrorContains(t, err, "message data")
}

func TestEmitWithoutSourceIDStartsChainAtTheDerivedEvent(t *testing.T) {
	adapter := testutil.NewAdapter([]byte("data"), nil)
	adapter.ID = nil
	msg := message.NewRunnerInput(message.NewRunnerMessage(adapter))
	envelope, eventID, err := buildEventEnvelope(msg, emitStableSource{}, "http", "p", "runners", 0, "events", "events", nil, nil, time.Time{})
	require.NoError(t, err)
	require.Empty(t, envelope.Metadata["eb.event.parentId"])
	require.Equal(t, eventID, envelope.Metadata["eb.event.rootId"])
}

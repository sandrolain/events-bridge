//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/creasty/defaults"
	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	testTopicSource    = "test-topic-source"
	testTopicTarget    = "test-topic-target"
	testTopicRoundtrip = "test-topic-roundtrip"
)

var (
	kafkaContainer testcontainers.Container
	kafkaBrokers   []string
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	// Setup Kafka container
	kafkaC, err := kafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		panic(fmt.Sprintf("failed to start Kafka container: %v", err))
	}
	kafkaContainer = kafkaC

	// Get broker address
	brokers, err := kafkaC.Brokers(ctx)
	if err != nil {
		panic(fmt.Sprintf("failed to get Kafka brokers: %v", err))
	}
	kafkaBrokers = brokers

	// Run tests
	code := m.Run()

	// Cleanup
	if err := kafkaContainer.Terminate(ctx); err != nil {
		fmt.Printf("failed to terminate Kafka container: %v\n", err)
	}

	os.Exit(code)
}

func TestKafkaSourceIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Setup source configuration
	sourceCfg := &SourceConfig{
		Brokers:           kafkaBrokers,
		GroupID:           "test-group",
		Topic:             testTopicSource,
		StartOffset:       "earliest",
		Partitions:        1,
		ReplicationFactor: 1,
	}

	// Create source
	source, err := NewSource(sourceCfg)
	require.NoError(t, err)
	defer source.Close()

	// Start producing messages
	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Setup runner to send test messages
	runnerCfg := &RunnerConfig{
		Brokers:           kafkaBrokers,
		Topic:             testTopicSource,
		Partitions:        1,
		ReplicationFactor: 1,
	}

	runner, err := NewRunner(runnerCfg)
	require.NoError(t, err)
	defer runner.Close()

	// Send test message
	testData := []byte("test message data")
	testID := []byte("test-id")
	testMsg := message.NewRunnerMessage(&TestMessage{
		id:   testID,
		data: testData,
		metadata: map[string]string{
			"test-header": "test-value",
		},
	})

	err = runner.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Wait for message to be received
	select {
	case receivedMsg := <-msgChan:
		assert.Equal(t, testID, receivedMsg.GetID())

		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		metadata, err := receivedMsg.GetSourceMetadata()
		require.NoError(t, err)
		assert.Equal(t, testTopicSource, metadata["topic"])
		assert.Equal(t, "0", metadata["partition"]) // Single partition
		assert.NotEmpty(t, metadata["offset"])

		// Acknowledge the message
		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for message")
	}
}

func TestKafkaRunnerIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Setup runner configuration
	runnerCfg := &RunnerConfig{
		Brokers:           kafkaBrokers,
		Topic:             testTopicTarget,
		Partitions:        1,
		ReplicationFactor: 1,
	}

	// Create runner
	runner, err := NewRunner(runnerCfg)
	require.NoError(t, err)
	defer runner.Close()

	// Create test message
	testData := []byte("integration test message")
	testID := []byte("integration-test-id")
	testMetadata := map[string]string{
		"test-header":    "test-value",
		"integration":    "true",
		"message-number": "42",
	}

	testMsg := message.NewRunnerMessage(&TestMessage{
		id:       testID,
		data:     testData,
		metadata: testMetadata,
	})

	// Send message through runner
	err = runner.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Setup source to verify message was sent
	sourceCfg := &SourceConfig{
		Brokers:           kafkaBrokers,
		GroupID:           "test-verify-group",
		Topic:             testTopicTarget,
		StartOffset:       "earliest",
		Partitions:        1,
		ReplicationFactor: 1,
	}

	source, err := NewSource(sourceCfg)
	require.NoError(t, err)
	defer source.Close()

	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Verify message was received
	select {
	case receivedMsg := <-msgChan:
		assert.Equal(t, testID, receivedMsg.GetID())

		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		// Acknowledge the message
		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for verification message")
	}
}

func TestKafkaRoundTripIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	traceProvider := sdktrace.NewTracerProvider()
	defer func() { _ = traceProvider.Shutdown(context.Background()) }()
	traceID, err := trace.TraceIDFromHex("01000000000000000000000000000001")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("0100000000000001")
	require.NoError(t, err)
	traceState, err := trace.ParseTraceState("vendor=value")
	require.NoError(t, err)
	remoteContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled, TraceState: traceState, Remote: true,
	})
	upstreamCtx, upstreamSpan := traceProvider.Tracer("kafka-integration").Start(trace.ContextWithRemoteSpanContext(ctx, remoteContext), "upstream")
	upstreamContext := trace.SpanContextFromContext(upstreamCtx)

	topicName := testTopicRoundtrip

	// Setup source
	sourceCfg := &SourceConfig{
		Brokers:           kafkaBrokers,
		GroupID:           "roundtrip-group",
		Topic:             topicName,
		StartOffset:       "earliest",
		Partitions:        1,
		ReplicationFactor: 1,
	}

	source, err := NewSource(sourceCfg)
	require.NoError(t, err)
	defer source.Close()

	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Setup runner
	runnerCfg := &RunnerConfig{
		Brokers:           kafkaBrokers,
		Topic:             topicName,
		Partitions:        1,
		ReplicationFactor: 1,
	}

	runner, err := NewRunner(runnerCfg)
	require.NoError(t, err)
	defer runner.Close()

	// Send multiple test messages
	numMessages := 5
	sentMessages := make(map[string][]byte)

	for i := 0; i < numMessages; i++ {
		testData := []byte(fmt.Sprintf("roundtrip message %d", i))
		testID := []byte(fmt.Sprintf("roundtrip-id-%d", i))

		testMsg := message.NewRunnerMessage(&TestMessage{
			id:   testID,
			data: testData,
			metadata: map[string]string{
				"message-index": fmt.Sprintf("%d", i),
				"test-type":     "roundtrip",
			},
		})

		err = runner.Process(upstreamCtx, message.NewRunnerInput(testMsg))
		require.NoError(t, err)

		sentMessages[string(testID)] = testData
	}
	upstreamSpan.End()

	// Receive and verify all messages
	receivedCount := 0
	for receivedCount < numMessages {
		select {
		case receivedMsg := <-msgChan:
			msgID := string(receivedMsg.GetID())
			expectedData, exists := sentMessages[msgID]
			require.True(t, exists, "received unexpected message ID: %s", msgID)

			data, err := receivedMsg.GetSourceData()
			require.NoError(t, err)
			assert.Equal(t, expectedData, data)
			carrier, ok := receivedMsg.GetOriginal().(message.TraceContextProvider)
			require.True(t, ok, "Kafka source message must expose its W3C carrier")
			extracted := (propagation.TraceContext{}).Extract(context.Background(), propagation.MapCarrier(carrier.W3CTraceContext()))
			extractedContext := trace.SpanContextFromContext(extracted)
			assert.Equal(t, upstreamContext.TraceID(), extractedContext.TraceID())
			assert.Equal(t, upstreamContext.SpanID(), extractedContext.SpanID())
			assert.Equal(t, upstreamContext.TraceState(), extractedContext.TraceState())
			assert.True(t, extractedContext.IsRemote())

			metadata, err := receivedMsg.GetSourceMetadata()
			require.NoError(t, err)
			assert.Equal(t, topicName, metadata["topic"])

			err = receivedMsg.Ack(nil)
			assert.NoError(t, err)

			receivedCount++

		case <-ctx.Done():
			t.Fatalf("timeout waiting for messages, received %d out of %d", receivedCount, numMessages)
		}
	}

	assert.Equal(t, numMessages, receivedCount)
}

// TestMessage is a test implementation of message.SourceMessage
type TestMessage struct {
	id       []byte
	data     []byte
	metadata map[string]string
}

func (m *TestMessage) GetID() []byte {
	return m.id
}

func (m *TestMessage) GetMetadata() (map[string]string, error) {
	return common.CopyMap(m.metadata, nil), nil
}

func (m *TestMessage) GetData() ([]byte, error) {
	return m.data, nil
}

func (m *TestMessage) Ack(*message.Reply) error {
	return nil
}

func (m *TestMessage) Nak() error {
	return nil
}

func TestKafkaSourceNakBlocksLaterAcksAndReplaysAfterRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	topic := "settlement-nak-replay"
	group := "settlement-nak-replay-group"
	sourceCfg := &SourceConfig{Brokers: kafkaBrokers, GroupID: group, Topic: topic, StartOffset: "earliest", Partitions: 1, ReplicationFactor: 1}
	runner, err := NewRunner(&RunnerConfig{Brokers: kafkaBrokers, Topic: topic, Partitions: 1, ReplicationFactor: 1})
	require.NoError(t, err)
	for _, body := range []string{"failed", "later"} {
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: []byte(body), data: []byte(body)}))))
	}
	require.NoError(t, runner.Close())
	source, err := NewSource(sourceCfg)
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 4)
	require.NoError(t, err)
	first, second := receiveKafkaMessage(t, ctx, ch), receiveKafkaMessage(t, ctx, ch)
	require.NoError(t, first.Nak())
	require.NoError(t, second.Ack(nil))
	require.NoError(t, source.Close())

	restarted, err := NewSource(sourceCfg)
	require.NoError(t, err)
	replay, err := restarted.Produce(ctx, 2)
	require.NoError(t, err)
	defer restarted.Close()
	got := receiveKafkaMessage(t, ctx, replay)
	data, err := got.GetSourceData()
	require.NoError(t, err)
	assert.Equal(t, []byte("failed"), data, "later ACK must not commit past the NAKed offset")
	require.NoError(t, got.Ack(nil))
}

func TestKafkaSourceEarlyAckWaitsForSlowEarlierMessage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	topic := "settlement-early-ack"
	group := "settlement-early-ack-group"
	runner, err := NewRunner(&RunnerConfig{Brokers: kafkaBrokers, Topic: topic, Partitions: 1, ReplicationFactor: 1})
	require.NoError(t, err)
	for _, body := range []string{"slow", "filtered"} {
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: []byte(body), data: []byte(body)}))))
	}
	require.NoError(t, runner.Close())
	cfg := &SourceConfig{Brokers: kafkaBrokers, GroupID: group, Topic: topic, StartOffset: "earliest", Partitions: 1, ReplicationFactor: 1}
	source, err := NewSource(cfg)
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 4)
	require.NoError(t, err)
	first, second := receiveKafkaMessage(t, ctx, ch), receiveKafkaMessage(t, ctx, ch)
	require.NoError(t, second.Ack(nil))
	require.NoError(t, source.Close())
	restarted, err := NewSource(cfg)
	require.NoError(t, err)
	replay, err := restarted.Produce(ctx, 2)
	require.NoError(t, err)
	defer restarted.Close()
	got := receiveKafkaMessage(t, ctx, replay)
	data, err := got.GetSourceData()
	require.NoError(t, err)
	assert.Equal(t, []byte("slow"), data, "early ACK must not overtake unfinished work")
	_ = first
}

func receiveKafkaMessage(t *testing.T, ctx context.Context, ch <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case msg := <-ch:
		if msg == nil {
			t.Fatal("Kafka source closed before delivery")
		}
		return msg
	case <-ctx.Done():
		t.Fatal("timeout waiting for Kafka message")
		return nil
	}
}

func TestKafkaRunnerDoesNotWaitForAFullBatch(t *testing.T) {
	cfg := &RunnerConfig{Brokers: kafkaBrokers, Topic: "runner-latency", Partitions: 1, ReplicationFactor: 1}
	require.NoError(t, defaults.Set(cfg))
	runner, err := NewRunner(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()
	process := func() error {
		return runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: []byte("id"), data: []byte("x")})))
	}
	require.NoError(t, process()) // opens the connection
	started := time.Now()
	for range 5 {
		require.NoError(t, process())
	}
	require.Less(t, time.Since(started), 2*time.Second)
}

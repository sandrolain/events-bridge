//go:build integration

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	redisTC "github.com/testcontainers/testcontainers-go/modules/redis"
)

const (
	testChannelPubSub = "test-channel-pubsub"
	testStreamName    = "test-stream"
	testConsumerGroup = "test-consumer-group"
	testConsumerName  = "test-consumer"
	testDataKey       = "data"
	testHeaderKey     = "test-header"
	testHeaderValue   = "test-value"
	testMsgTypeKey    = "msg-type"
)

var (
	redisContainer testcontainers.Container
	redisAddress   string
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	// Setup Redis container
	redisC, err := redisTC.Run(ctx, "redis:7.4.12-alpine")
	if err != nil {
		panic(fmt.Sprintf("failed to start Redis container: %v", err))
	}
	redisContainer = redisC

	// Get Redis address
	host, err := redisC.Host(ctx)
	if err != nil {
		panic(fmt.Sprintf("failed to get Redis host: %v", err))
	}
	port, err := redisC.MappedPort(ctx, "6379/tcp")
	if err != nil {
		panic(fmt.Sprintf("failed to get Redis port: %v", err))
	}
	redisAddress = fmt.Sprintf("%s:%s", host, port.Port())

	// Run tests
	code := m.Run()

	// Cleanup
	if err := redisContainer.Terminate(ctx); err != nil {
		slog.Error("failed to terminate Redis container", "err", err)
	}

	os.Exit(code)
}

func TestRedisPubSubIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Setup source configuration for PubSub
	sourceCfg := &SourceConfig{
		Address: redisAddress,
		Channel: testChannelPubSub,
	}

	// Create source
	source, err := NewSource(sourceCfg)
	require.NoError(t, err)

	// Start consuming messages
	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Setup target to send test messages
	targetCfg := &RunnerConfig{
		Address: redisAddress,
		Channel: testChannelPubSub,
	}

	target, err := NewRunner(targetCfg)
	require.NoError(t, err)
	defer target.Close()

	// Send test message
	testData := []byte("test pubsub message data")
	testID := []byte("pubsub-test-id")
	testMsg := message.NewRunnerMessage(&TestMessage{
		id:   testID,
		data: testData,
		metadata: map[string]string{
			testHeaderKey:  testHeaderValue,
			testMsgTypeKey: "pubsub",
		},
	})

	err = target.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Wait for message to be received
	select {
	case receivedMsg := <-msgChan:
		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		metadata, err := receivedMsg.GetSourceMetadata()
		require.NoError(t, err)
		assert.Equal(t, testChannelPubSub, metadata["channel"])

		// Acknowledge the message
		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for pubsub message")
	}

	// Close source explicitly before test ends
	source.Close()
}

func TestRedisServiceGetIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	service, err := NewService(&ServiceConfig{Address: redisAddress, Timeout: 2 * time.Second})
	require.NoError(t, err)
	defer service.Close()
	reader := service.(connectors.KeyValueReader)
	writer := service.(connectors.KeyValueWriter)
	require.NoError(t, writer.Set(ctx, "service:integration", []byte("value"), time.Minute))

	value, found, err := reader.Get(ctx, "service:integration")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "value", string(value))
	value, found, err = reader.Get(ctx, "service:missing")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, value)
	require.NoError(t, writer.Delete(ctx, "service:integration"))
	value, found, err = reader.Get(ctx, "service:integration")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, value)
	require.NoError(t, writer.Delete(ctx, "service:missing"))
}

func TestRedisChannelFromMetadataIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dynamicChannel := "dynamic-test-channel"

	// Setup source for dynamic channel
	sourceCfg := &SourceConfig{
		Address: redisAddress,
		Channel: dynamicChannel,
	}

	source, err := NewSource(sourceCfg)
	require.NoError(t, err)

	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Setup target with channel from metadata
	targetCfg := &RunnerConfig{
		Address:                redisAddress,
		Channel:                dynamicChannel, // Fallback channel
		ChannelFromMetadataKey: "target-channel",
	}

	target, err := NewRunner(targetCfg)
	require.NoError(t, err)
	defer target.Close()

	// Send test message with channel in metadata
	testData := []byte("dynamic channel test message")
	testID := []byte("dynamic-channel-test-id")
	testMsg := message.NewRunnerMessage(&TestMessage{
		id:   testID,
		data: testData,
		metadata: map[string]string{
			"target-channel": dynamicChannel,
			"test-type":      "dynamic-channel",
		},
	})

	err = target.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Wait for message to be received
	select {
	case receivedMsg := <-msgChan:
		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		metadata, err := receivedMsg.GetSourceMetadata()
		require.NoError(t, err)
		assert.Equal(t, dynamicChannel, metadata["channel"])

		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for dynamic channel message")
	}

	// Close source explicitly before test ends
	source.Close()
}

func TestRedisStreamIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Setup stream source configuration without consumer group
	sourceCfg := &SourceConfig{
		Address:       redisAddress,
		Stream:        testStreamName,
		StreamDataKey: testDataKey,
		LastID:        "0", // Start from beginning for testing
	}

	// Create stream source
	source, err := NewSource(sourceCfg)
	require.NoError(t, err)

	// Start consuming messages
	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Wait a bit for the stream consumer to be ready
	time.Sleep(100 * time.Millisecond)

	// Setup stream target
	targetCfg := &RunnerConfig{
		Address:       redisAddress,
		Stream:        testStreamName,
		StreamDataKey: testDataKey,
	}

	target, err := NewRunner(targetCfg)
	require.NoError(t, err)
	defer target.Close()

	// Send test message
	testData := []byte("test stream message data")
	testID := []byte("stream-test-id")
	testMsg := message.NewRunnerMessage(&TestMessage{
		id:   testID,
		data: testData,
		metadata: map[string]string{
			testHeaderKey:  testHeaderValue,
			testMsgTypeKey: "stream",
		},
	})

	err = target.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Wait for message to be received
	select {
	case receivedMsg := <-msgChan:
		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		metadata, err := receivedMsg.GetSourceMetadata()
		require.NoError(t, err)
		assert.Contains(t, metadata, "id") // Stream message should have ID

		// Acknowledge the message
		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for stream message")
	}

	// Close source explicitly before test ends
	source.Close()
}

func TestRedisStreamWithConsumerGroupIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Use a different stream name for consumer group test to avoid conflicts
	consumerGroupStreamName := "test-stream-consumer-group"

	// Setup stream source configuration with consumer group
	sourceCfg := &SourceConfig{
		Address:       redisAddress,
		Stream:        consumerGroupStreamName,
		ConsumerGroup: testConsumerGroup,
		ConsumerName:  testConsumerName,
		StreamDataKey: testDataKey,
	}

	// Create stream source
	source, err := NewSource(sourceCfg)
	require.NoError(t, err)

	// Start consuming messages
	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Wait a bit for the stream consumer to be ready
	time.Sleep(100 * time.Millisecond)

	// Setup stream target
	targetCfg := &RunnerConfig{
		Address:       redisAddress,
		Stream:        consumerGroupStreamName,
		StreamDataKey: testDataKey,
	}

	target, err := NewRunner(targetCfg)
	require.NoError(t, err)
	defer target.Close()

	// Send test message
	testData := []byte("test consumer group stream message")
	testID := []byte("consumer-group-test-id")
	testMsg := message.NewRunnerMessage(&TestMessage{
		id:   testID,
		data: testData,
		metadata: map[string]string{
			testHeaderKey:    testHeaderValue,
			testMsgTypeKey:   "stream-consumer-group",
			"consumer-group": testConsumerGroup,
		},
	})

	err = target.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Wait for message to be received
	select {
	case receivedMsg := <-msgChan:
		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		metadata, err := receivedMsg.GetSourceMetadata()
		require.NoError(t, err)
		assert.Contains(t, metadata, "id") // Stream message should have ID

		// Acknowledge the message
		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for consumer group stream message")
	}

	// Close source explicitly before test ends
	source.Close()
}

func TestRedisStreamSettlementIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, group := "settlement-"+fmt.Sprint(time.Now().UnixNano()), "settlement-group"
	client := redis.NewClient(&redis.Options{Addr: redisAddress})
	defer client.Close()
	_, err := client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": "one"}}).Result()
	require.NoError(t, err)
	first := &SourceConfig{Address: redisAddress, Stream: stream, ConsumerGroup: group, ConsumerName: "first", ClaimMinIdle: time.Hour}
	source, err := NewSource(first)
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 2)
	require.NoError(t, err)
	var unsettled *message.RunnerMessage
	select {
	case unsettled = <-ch:
	case <-ctx.Done():
		t.Fatal("timed out waiting for message")
	}
	require.NoError(t, unsettled.Nak())
	require.NoError(t, source.Close())
	pending, err := client.XPending(ctx, stream, group).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), pending.Count)

	second := &SourceConfig{Address: redisAddress, Stream: stream, ConsumerGroup: group, ConsumerName: "first", ClaimMinIdle: time.Hour}
	source, err = NewSource(second)
	require.NoError(t, err)
	ch, err = source.Produce(ctx, 128)
	require.NoError(t, err)
	select {
	case recovered := <-ch:
		require.NoError(t, recovered.Ack(nil))
	case <-ctx.Done():
		t.Fatal("timed out recovering pending message")
	}
	require.NoError(t, source.Close())
	pending, err = client.XPending(ctx, stream, group).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), pending.Count)
}

func TestRedisStreamRestartRecoversMoreThan100AndReadsNewEntriesIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, group := "recovery-"+fmt.Sprint(time.Now().UnixNano()), "recovery-group"
	client := redis.NewClient(&redis.Options{Addr: redisAddress})
	defer client.Close()
	require.NoError(t, client.XGroupCreateMkStream(ctx, stream, group, "0").Err())
	for i := 0; i < 205; i++ {
		require.NoError(t, client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": fmt.Sprint(i)}}).Err())
	}
	// Seed every entry as pending for the consumer that will restart.
	for i := 0; i < 205; i++ {
		_, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: "worker", Streams: []string{stream, ">"}, Count: 1}).Result()
		require.NoError(t, err)
	}
	source, err := NewSource(&SourceConfig{Address: redisAddress, Stream: stream, ConsumerGroup: group, ConsumerName: "worker", ClaimMinIdle: time.Hour})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 220)
	require.NoError(t, err)
	seen := map[string]bool{}
	for len(seen) < 205 {
		select {
		case m := <-ch:
			meta, err := m.GetSourceMetadata()
			require.NoError(t, err)
			id := meta["id"]
			require.False(t, seen[id])
			seen[id] = true
			require.NoError(t, m.Ack(nil))
		case <-ctx.Done():
			t.Fatalf("recovered %d entries", len(seen))
		}
	}
	require.NoError(t, client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": "new"}}).Err())
	select {
	case m := <-ch:
		data, err := m.GetSourceData()
		require.NoError(t, err)
		require.Equal(t, []byte("new"), data)
		require.NoError(t, m.Ack(nil))
	case <-ctx.Done():
		t.Fatal("new entry was not delivered")
	}
	require.NoError(t, source.Close())
}

func TestRedisStreamReclaimsOtherConsumerEntryIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, group := "reclaim-valid-"+fmt.Sprint(time.Now().UnixNano()), "reclaim-group"
	client := redis.NewClient(&redis.Options{Addr: redisAddress})
	defer client.Close()
	require.NoError(t, client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": "claimed"}}).Err())
	require.NoError(t, client.XGroupCreateMkStream(ctx, stream, group, "0").Err())
	_, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: "other", Streams: []string{stream, ">"}, Count: 1}).Result()
	require.NoError(t, err)
	source, err := NewSource(&SourceConfig{Address: redisAddress, Stream: stream, ConsumerGroup: group, ConsumerName: "worker", ClaimMinIdle: 10 * time.Millisecond})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 1)
	require.NoError(t, err)
	defer source.Close()
	select {
	case m := <-ch:
		data, err := m.GetSourceData()
		require.NoError(t, err)
		require.Equal(t, []byte("claimed"), data)
		require.NoError(t, m.Ack(nil))
	case <-ctx.Done():
		t.Fatal("entry was not reclaimed")
	}
}

func TestRedisStreamReclaimsDeletedPendingAndDeliversLiveEntryIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, group := "reclaim-"+fmt.Sprint(time.Now().UnixNano()), "reclaim-group"
	client := redis.NewClient(&redis.Options{Addr: redisAddress})
	defer client.Close()
	entry, err := client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": "gone"}}).Result()
	require.NoError(t, err)
	require.NoError(t, client.XGroupCreateMkStream(ctx, stream, group, "0").Err())
	_, err = client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: "other", Streams: []string{stream, ">"}, Count: 1}).Result()
	require.NoError(t, err)
	// Deleted pending payloads must be acknowledged and skipped.
	require.NoError(t, client.XDel(ctx, stream, entry).Err())
	require.NoError(t, client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": "live"}}).Err())
	source, err := NewSource(&SourceConfig{Address: redisAddress, Stream: stream, ConsumerGroup: group, ConsumerName: "worker", ClaimMinIdle: 10 * time.Millisecond})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 2)
	require.NoError(t, err)
	select {
	case msg := <-ch:
		data, e := msg.GetSourceData()
		require.NoError(t, e)
		assert.Equal(t, []byte("live"), data)
		require.NoError(t, msg.Ack(nil))
	case <-ctx.Done():
		t.Fatal("timed out waiting for live entry")
	}
	require.Eventually(t, func() bool {
		pending, err := client.XPending(ctx, stream, group).Result()
		return err == nil && pending.Count == 0
	}, 5*time.Second, 50*time.Millisecond)
	require.NoError(t, source.Close())
}

func TestRedisStreamAckAfterCloseErrorsAndLeavesPendingIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, group := "closed-"+fmt.Sprint(time.Now().UnixNano()), "closed-group"
	client := redis.NewClient(&redis.Options{Addr: redisAddress})
	defer client.Close()
	require.NoError(t, client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"data": "x"}}).Err())
	source, err := NewSource(&SourceConfig{Address: redisAddress, Stream: stream, ConsumerGroup: group, ConsumerName: "worker"})
	require.NoError(t, err)
	ch, err := source.Produce(ctx, 1)
	require.NoError(t, err)
	var msg *message.RunnerMessage
	select {
	case msg = <-ch:
	case <-ctx.Done():
		t.Fatal("timed out waiting for pending entry")
	}
	require.NoError(t, source.Close())
	assert.Error(t, msg.Ack(nil))
	pending, err := client.XPending(ctx, stream, group).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), pending.Count)
}

func TestRedisStreamDynamicStreamNameIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dynamicStreamName := "dynamic-test-stream"

	// Setup stream source for dynamic stream
	sourceCfg := &SourceConfig{
		Address:       redisAddress,
		Stream:        dynamicStreamName,
		StreamDataKey: testDataKey,
		LastID:        "0", // Start from beginning for testing
	}

	source, err := NewSource(sourceCfg)
	require.NoError(t, err)

	msgChan, err := source.Produce(context.Background(), 10)
	require.NoError(t, err)

	// Wait a bit for the stream consumer to be ready
	time.Sleep(100 * time.Millisecond)

	// Setup target with stream from metadata
	targetCfg := &RunnerConfig{
		Address:               redisAddress,
		Stream:                dynamicStreamName, // Fallback stream
		StreamFromMetadataKey: "target-stream",
		StreamDataKey:         testDataKey,
	}

	target, err := NewRunner(targetCfg)
	require.NoError(t, err)
	defer target.Close()

	// Send test message with stream in metadata
	testData := []byte("dynamic stream test message")
	testID := []byte("dynamic-stream-test-id")
	testMsg := message.NewRunnerMessage(&TestMessage{
		id:   testID,
		data: testData,
		metadata: map[string]string{
			"target-stream": dynamicStreamName,
			"test-type":     "dynamic-stream",
		},
	})

	err = target.Process(context.Background(), message.NewRunnerInput(testMsg))
	require.NoError(t, err)

	// Wait for message to be received
	select {
	case receivedMsg := <-msgChan:
		data, err := receivedMsg.GetSourceData()
		require.NoError(t, err)
		assert.Equal(t, testData, data)

		metadata, err := receivedMsg.GetSourceMetadata()
		require.NoError(t, err)
		assert.Contains(t, metadata, "id") // Stream message should have ID

		err = receivedMsg.Ack(nil)
		assert.NoError(t, err)

	case <-ctx.Done():
		t.Fatal("timeout waiting for dynamic stream message")
	}

	// Close source explicitly before test ends
	source.Close()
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
	meta := make(map[string]string)
	for k, v := range m.metadata {
		meta[k] = v
	}
	return meta, nil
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

//go:build e2e

package eventse2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/testers/e2e/internal/bridgefixture"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// kafkaDelivery includes the time to join a new consumer group, several seconds on a slow machine.
const kafkaDelivery = 30 * time.Second

func TestKafkaPipeline(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_KAFKA_E2E") != "1" {
		t.Skip("run through task test-e2e-kafka")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	broker, err := kafkacontainer.Run(ctx, "confluentinc/confluent-local:7.5.0")
	require.NoError(t, err)
	t.Cleanup(func() {
		started := time.Now()
		require.NoError(t, broker.Terminate(context.Background()))
		t.Logf("Kafka fixture cleanup completed in %s", time.Since(started))
	})
	brokers, err := broker.Brokers(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, brokers)

	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	runDir := t.TempDir()
	binDir := filepath.Join(runDir, "bin")
	require.NoError(t, bridgefixture.Build(ctx, root, binDir, filepath.Join(runDir, "tmp"), "kafka", "jsonata"))
	binary := filepath.Join(binDir, "events-bridge")
	topicSuffix := fmt.Sprintf("%d", time.Now().UnixNano())

	t.Run("binary-payload-and-key-commit-after-publication", func(t *testing.T) {
		sourceTopic := "e2e-source-" + topicSuffix
		targetTopic := "e2e-target-" + topicSuffix
		group := "e2e-group-" + topicSuffix
		address := kafka.TCP(brokers[0])
		producer := &kafka.Writer{Addr: address, Topic: sourceTopic, Balancer: &kafka.Hash{}}
		t.Cleanup(func() { require.NoError(t, producer.Close()) })
		payload := []byte{0x00, 0xff, 0x7f, 0x0a, 0x80}
		key := []byte("event-key-42")

		startBridge(t, binary, kafkaPipelineConfig(brokers, sourceTopic, targetTopic, group, false))
		waitKafkaTopics(t, ctx, brokers, sourceTopic, targetTopic)
		writeCtx, writeCancel := context.WithTimeout(ctx, eventTimeout)
		defer writeCancel()
		require.NoError(t, producer.WriteMessages(writeCtx, kafka.Message{Key: key, Value: payload}))

		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers, Topic: targetTopic, GroupID: "verify-" + group,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 1024,
		})
		t.Cleanup(func() { require.NoError(t, reader.Close()) })
		readCtx, readCancel := context.WithTimeout(ctx, kafkaDelivery)
		defer readCancel()
		received, err := reader.FetchMessage(readCtx)
		require.NoError(t, err)
		require.Equal(t, key, received.Key)
		require.Equal(t, payload, received.Value)

		client := kafka.Client{Addr: address, Timeout: eventTimeout}
		var lastOffset int64 = -2
		var lastOffsetError error
		committed := assert.Eventually(t, func() bool {
			response, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
				GroupID: group, Topics: map[string][]int{sourceTopic: {0}},
			})
			if err != nil || response == nil || response.Error != nil {
				lastOffsetError = err
				if response != nil {
					lastOffsetError = response.Error
				}
				return false
			}
			partitions := response.Topics[sourceTopic]
			if len(partitions) == 1 {
				lastOffset = partitions[0].CommittedOffset
			}
			return lastOffset == 1
		}, kafkaDelivery, 100*time.Millisecond)
		require.True(t, committed, "source group committed offset %d (last fetch error: %v)", lastOffset, lastOffsetError)
	})

	t.Run("invalid-payload-is-not-published-or-committed", func(t *testing.T) {
		sourceTopic := "e2e-invalid-source-" + topicSuffix
		targetTopic := "e2e-invalid-target-" + topicSuffix
		group := "e2e-invalid-group-" + topicSuffix
		address := kafka.TCP(brokers[0])
		producer := &kafka.Writer{Addr: address, Topic: sourceTopic, Balancer: &kafka.Hash{}}
		t.Cleanup(func() { require.NoError(t, producer.Close()) })
		logPath := startBridge(t, binary, kafkaPipelineConfig(brokers, sourceTopic, targetTopic, group, true))
		waitKafkaTopics(t, ctx, brokers, sourceTopic, targetTopic)
		writeCtx, writeCancel := context.WithTimeout(ctx, eventTimeout)
		defer writeCancel()
		require.NoError(t, producer.WriteMessages(writeCtx, kafka.Message{Key: []byte("invalid-key"), Value: []byte(`{"value":`)}))

		require.Eventually(t, func() bool {
			contents, err := os.ReadFile(logPath)
			return err == nil && strings.Contains(string(contents), "error processing message")
		}, kafkaDelivery, 50*time.Millisecond, "bridge did not report the invalid event")

		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers, Topic: targetTopic, GroupID: "verify-" + group,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 1024,
		})
		readCtx, readCancel := context.WithTimeout(ctx, time.Second)
		defer readCancel()
		_, err := reader.FetchMessage(readCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, reader.Close())

		client := kafka.Client{Addr: address, Timeout: eventTimeout}
		response, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			GroupID: group, Topics: map[string][]int{sourceTopic: {0}},
		})
		require.NoError(t, err)
		require.NoError(t, response.Error)
		partitions := response.Topics[sourceTopic]
		require.True(t, len(partitions) == 0 || partitions[0].CommittedOffset < 0,
			"invalid event unexpectedly committed: %+v", partitions)
	})
}

func waitKafkaTopics(t *testing.T, ctx context.Context, brokers []string, topics ...string) {
	t.Helper()
	started := time.Now()
	client := kafka.Client{Addr: kafka.TCP(brokers[0]), Timeout: eventTimeout}
	require.Eventually(t, func() bool {
		response, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: topics})
		if err != nil {
			return false
		}
		for _, name := range topics {
			found := false
			for _, topic := range response.Topics {
				if topic.Name == name && topic.Error == nil && len(topic.Partitions) > 0 {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond, "Kafka topics were not ready: %v", topics)
	t.Logf("Kafka topics %v ready in %s", topics, time.Since(started))
}

func kafkaPipelineConfig(brokers []string, sourceTopic, targetTopic, group string, transformPayload bool) config.Config {
	runners := make([]connectors.RunnerConfig, 0, 2)
	if transformPayload {
		runners = append(runners, transform(`{"value": $uppercase(value)}`))
	}
	runners = append(runners, connectors.RunnerConfig{
		Type: "kafka",
		Options: map[string]any{
			"brokers": brokers, "topic": targetTopic, "partitions": 1,
			"replicationFactor": 1, "batchSize": 1,
		},
	})
	return config.Config{
		Source: connectors.SourceConfig{Type: "kafka", Options: map[string]any{
			"brokers": brokers, "groupId": group, "topic": sourceTopic,
			"partitions": 1, "replicationFactor": 1, "startOffset": "earliest",
		}},
		Runners: runners,
	}
}

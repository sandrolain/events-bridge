//go:build integration

package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func newTopicSource(t *testing.T, topic string) *KafkaSource {
	t.Helper()
	source, err := NewSource(&SourceConfig{
		Brokers: kafkaBrokers, GroupID: topic + "-group", Topic: topic, Partitions: 1, ReplicationFactor: 1,
		StartOffset: "earliest", MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 500 * time.Millisecond,
	})
	require.NoError(t, err)
	return source.(*KafkaSource)
}

func writeToPartition(ctx context.Context, topic string, partition int, value string) error {
	conn, err := kafka.DialLeader(ctx, "tcp", kafkaBrokers[0], topic, partition)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	_, err = conn.WriteMessages(kafka.Message{Value: []byte(value)})
	return err
}

// A source that joins its group before the new topic is visible gets no partition. It must not
// stay silent. Many sources start together, because one source rarely meets the problem.
func TestKafkaSourcesReceiveFromNewTopicsIntegration(t *testing.T) {
	const sources = 25
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	results := make(chan string, sources)
	for i := range sources {
		topic := fmt.Sprintf("new-topic-%d", i)
		source := newTopicSource(t, topic)
		t.Cleanup(func() { require.NoError(t, source.Close()) })
		go func() {
			started := time.Now()
			events, err := source.Produce(ctx, 1)
			if err != nil {
				results <- fmt.Sprintf("%s: start: %v", topic, err)
				return
			}
			for writeToPartition(ctx, topic, 0, "event") != nil && ctx.Err() == nil {
				time.Sleep(100 * time.Millisecond)
			}
			select {
			case <-events:
				t.Logf("%s received after %s", topic, time.Since(started).Round(time.Millisecond))
				results <- ""
			case <-ctx.Done():
				results <- topic + ": no event"
			}
		}()
	}
	var failures []string
	for range sources {
		if failure := <-results; failure != "" {
			failures = append(failures, failure)
		}
	}
	require.Empty(t, failures, strings.Join(failures, "\n"))
}

// A partition that appears after the source joined its group must be read as well.
func TestKafkaSourceReceivesFromAddedPartitionIntegration(t *testing.T) {
	const topic = "added-partition"
	source := newTopicSource(t, topic)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	events, err := source.Produce(t.Context(), 1)
	require.NoError(t, err)
	receive := func(want string) {
		t.Helper()
		select {
		case event := <-events:
			data, err := event.GetData()
			require.NoError(t, err)
			require.Equal(t, want, string(data))
			require.NoError(t, event.Ack(nil))
		case <-time.After(30 * time.Second):
			t.Fatalf("no event %q", want)
		}
	}
	require.Eventually(t, func() bool { return writeToPartition(t.Context(), topic, 0, "first") == nil }, 20*time.Second, 200*time.Millisecond)
	receive("first")

	client := &kafka.Client{Addr: kafka.TCP(kafkaBrokers...), Timeout: 10 * time.Second}
	response, err := client.CreatePartitions(t.Context(), &kafka.CreatePartitionsRequest{Topics: []kafka.TopicPartitionsConfig{{Name: topic, Count: 2}}})
	require.NoError(t, err)
	require.NoError(t, response.Errors[topic])
	require.Eventually(t, func() bool { return writeToPartition(t.Context(), topic, 1, "second") == nil }, 20*time.Second, 200*time.Millisecond)
	receive("second")
}

//go:build integration

package bridge

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
	kafkamodule "github.com/testcontainers/testcontainers-go/modules/kafka"
)

const (
	onFailureSourceTopic = "on-failure-source"
	onFailureFailedTopic = "on-failure-failed"
	onFailureGroupID     = "on-failure-group"
)

// kafkaFixtureSource reads a fixed number of messages from one consumer group, the way the
// Kafka source does. The Kafka connector is a plugin package, so the bridge test wires its own.
type kafkaFixtureSource struct {
	reader *kafka.Reader
	count  int
}

func (s *kafkaFixtureSource) Produce(ctx context.Context, _ int) (<-chan *message.RunnerMessage, error) {
	out := make(chan *message.RunnerMessage)
	go func() {
		defer close(out)
		for range s.count {
			km, err := s.reader.FetchMessage(ctx)
			if err != nil {
				return
			}
			select {
			case out <- message.NewRunnerMessage(&kafkaFixtureMessage{reader: s.reader, msg: km}):
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

func (s *kafkaFixtureSource) Close() error { return s.reader.Close() }

// kafkaFixtureMessage commits its offset on ACK, as the Kafka source does. NAK leaves it uncommitted.
type kafkaFixtureMessage struct {
	reader *kafka.Reader
	msg    kafka.Message
}

func (m *kafkaFixtureMessage) GetID() []byte {
	return []byte(fmt.Sprintf("%d/%d", m.msg.Partition, m.msg.Offset))
}

func (m *kafkaFixtureMessage) GetMetadata() (map[string]string, error) {
	return map[string]string{"kafka.topic": m.msg.Topic}, nil
}

func (m *kafkaFixtureMessage) GetData() ([]byte, error) { return m.msg.Value, nil }

func (m *kafkaFixtureMessage) Ack(*message.Reply) error {
	return m.reader.CommitMessages(context.Background(), m.msg)
}

func (m *kafkaFixtureMessage) Nak() error { return nil }

// poisonRunner fails on the poison payload and passes everything else.
type poisonRunner struct{}

func (poisonRunner) Process(_ context.Context, input *message.RunnerInput) error {
	data, err := input.GetData()
	if err != nil {
		return err
	}
	if string(data) == "poison" {
		return fmt.Errorf("cannot transform poison payload")
	}
	return nil
}

func (poisonRunner) Close() error { return nil }

// kafkaFailureRunner publishes the failure record to the failure topic.
type kafkaFailureRunner struct{ writer *kafka.Writer }

func (r *kafkaFailureRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	data, err := input.GetData()
	if err != nil {
		return err
	}
	meta, err := input.GetMetadata()
	if err != nil {
		return err
	}
	headers := make([]kafka.Header, 0, len(meta))
	for key, value := range meta {
		headers = append(headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	return r.writer.WriteMessages(ctx, kafka.Message{Value: data, Headers: headers})
}

func (r *kafkaFailureRunner) Close() error { return r.writer.Close() }

func TestOnFailurePoisonKafkaEventReachesFailureTopicAndLaterOffsetsCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	kafkaC, err := kafkamodule.Run(ctx, "confluentinc/confluent-local:7.5.0")
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := kafkaC.Terminate(context.Background()); err != nil {
			t.Logf("terminate Kafka container: %v", err)
		}
	})
	brokers, err := kafkaC.Brokers(ctx)
	require.NoError(t, err)
	addr := kafka.TCP(brokers...)
	client := &kafka.Client{Addr: addr}
	_, err = client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{
		{Topic: onFailureSourceTopic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: onFailureFailedTopic, NumPartitions: 1, ReplicationFactor: 1},
	}})
	require.NoError(t, err)

	// The poison event is first, so a later offset can only commit if the poison event was settled.
	seed := &kafka.Writer{Addr: addr, Topic: onFailureSourceTopic}
	require.NoError(t, seed.WriteMessages(ctx,
		kafka.Message{Value: []byte("poison")},
		kafka.Message{Value: []byte("good")},
	))
	require.NoError(t, seed.Close())

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  onFailureGroupID,
		Topic:    onFailureSourceTopic,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	failureWriter := &kafka.Writer{Addr: addr, Topic: onFailureFailedTopic}
	bridge := &EventsBridge{
		cfg:                         &config.Config{Source: connectors.SourceConfig{Type: "kafka"}},
		logger:                      newTestLogger(),
		source:                      &kafkaFixtureSource{reader: reader, count: 2},
		runners:                     []RunnerItem{{Runner: poisonRunner{}, Config: connectors.RunnerConfig{Type: "poison"}}},
		onFailureRunners:            []RunnerItem{{Runner: &kafkaFailureRunner{writer: failureWriter}, Config: connectors.RunnerConfig{Type: "kafka"}}},
		settlementCapabilities:      connectors.SettlementCapabilities{Ack: true},
		settlementCapabilitiesKnown: true,
	}
	require.NoError(t, bridge.Run(ctx))
	require.NoError(t, bridge.Close())

	// The failure topic holds the poison payload with its error metadata.
	failed := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: onFailureFailedTopic, Partition: 0, MinBytes: 1, MaxBytes: 10e6})
	t.Cleanup(func() { _ = failed.Close() })
	require.NoError(t, failed.SetOffset(kafka.FirstOffset))
	record, err := failed.FetchMessage(ctx)
	require.NoError(t, err)
	require.Equal(t, "poison", string(record.Value))
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	require.Equal(t, "0", headers["eb.error.runnerIndex"])
	require.Equal(t, "poison", headers["eb.error.runnerType"])
	require.Equal(t, "transient", headers["eb.error.class"])
	require.Contains(t, headers["eb.error.message"], "cannot transform poison payload")

	// The group committed past both events: the poison offset was ACKed and the good one followed.
	committed, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: onFailureGroupID,
		Topics:  map[string][]int{onFailureSourceTopic: {0}},
	})
	require.NoError(t, err)
	partitions := committed.Topics[onFailureSourceTopic]
	require.Len(t, partitions, 1)
	require.Equal(t, int64(2), partitions[0].CommittedOffset, "group offset after poison (0) and good (1) events; got "+strconv.FormatInt(partitions[0].CommittedOffset, 10))
}

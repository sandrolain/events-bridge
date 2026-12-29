package main

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

var errNoBrokers = errors.New("invalid Kafka config: at least one broker is required")

// connectTimeout limits the check of the topic, which would otherwise wait for a silent broker.
const connectTimeout = 15 * time.Second

func ensureKafkaTopic(s *slog.Logger, brokers []string, topic string, partitions int, replicationFactor int) error {
	return ensureKafkaTopicWithDialer(s, kafka.DefaultDialer, brokers, topic, partitions, replicationFactor)
}

// ensureKafkaTopicWithDialer creates a Kafka topic using a custom dialer with TLS/SASL support.
func ensureKafkaTopicWithDialer(s *slog.Logger, dialer *kafka.Dialer, brokers []string, topic string, partitions int, replicationFactor int) error {
	if len(brokers) == 0 {
		return errNoBrokers
	}
	s.Info("ensuring Kafka topic exists", "brokers", brokers, "topic", topic, "partitions", partitions, "replicationFactor", replicationFactor)
	if partitions <= 0 {
		partitions = 1
	}
	if replicationFactor <= 0 {
		replicationFactor = 1
	}

	conn, err := dialer.Dial("tcp", brokers[0])
	if err != nil {
		return fmt.Errorf("error connecting to Kafka: %w", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			s.Error("error closing Kafka connection", "err", err)
		}
	}()

	if err := conn.SetDeadline(time.Now().Add(connectTimeout)); err != nil {
		return fmt.Errorf("error setting Kafka connection deadline: %w", err)
	}
	err = conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	})
	if err != nil {
		return fmt.Errorf("error creating Kafka topic: %w", err)
	}
	return waitForPartitions(conn, topic)
}

// waitForPartitions returns when the broker lists the partitions of the topic, which can happen
// after the creation. A consumer that joins its group earlier gets no partition.
func waitForPartitions(conn *kafka.Conn, topic string) error {
	for deadline := time.Now().Add(connectTimeout); ; time.Sleep(100 * time.Millisecond) {
		partitions, err := conn.ReadPartitions(topic)
		if err == nil && len(partitions) > 0 {
			return nil
		}
		var kafkaError kafka.Error
		if err != nil && !errors.As(err, &kafkaError) {
			return fmt.Errorf("error reading Kafka topic partitions: %w", err)
		}
		if time.Now().After(deadline) {
			return errors.Join(fmt.Errorf("partitions of Kafka topic %s are not available", topic), err)
		}
	}
}

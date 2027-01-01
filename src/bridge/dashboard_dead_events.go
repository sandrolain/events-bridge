package bridge

import (
	"context"
	"log/slog"
	"sort"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/dashboard"
)

type brokerDeadEventStore struct {
	broker        *broker.Broker
	subscriptions []broker.Subscription
	logger        *slog.Logger
}

func (s *brokerDeadEventStore) DeadQueues() []dashboard.DeadQueue {
	stats := s.broker.Stats()
	queues := make([]dashboard.DeadQueue, 0, len(s.subscriptions))
	for _, subscription := range s.subscriptions {
		queue := stats.Queues[subscription.Pipeline+"/"+subscription.Topic]
		queues = append(queues, dashboard.DeadQueue{Pipeline: subscription.Pipeline, Topic: subscription.Topic, Dead: queue.Dead})
	}
	sort.Slice(queues, func(i, j int) bool {
		if queues[i].Pipeline == queues[j].Pipeline {
			return queues[i].Topic < queues[j].Topic
		}
		return queues[i].Pipeline < queues[j].Pipeline
	})
	return queues
}

func (s *brokerDeadEventStore) DeadEvents(pipeline, topic string, limit, offset int) ([]dashboard.DeadEventInfo, error) {
	events, err := s.broker.DeadEvents(context.Background(), pipeline, topic, limit, offset)
	if err != nil {
		return nil, err
	}
	result := make([]dashboard.DeadEventInfo, 0, len(events))
	for _, event := range events {
		metadata := map[string]string{}
		if envelope, err := decodeEventEnvelope(event.Body); err == nil && envelope.Metadata != nil {
			metadata = envelope.Metadata
		}
		result = append(result, dashboard.DeadEventInfo{
			ID: event.ID, Pipeline: event.Pipeline, Topic: event.Topic,
			Attempts: event.Attempts, Created: event.Created, Size: len(event.Body), Metadata: metadata,
		})
	}
	return result, nil
}

func (s *brokerDeadEventStore) RequeueDead(pipeline, topic, id string) error {
	if err := s.broker.RequeueDead(context.Background(), pipeline, topic, id, withoutExpiry); err != nil {
		return err
	}
	s.logger.Info("requeued dead event", "pipeline", pipeline, "topic", topic, "id", id)
	return nil
}

func (s *brokerDeadEventStore) DeleteDead(pipeline, topic, id string) error {
	if err := s.broker.DeleteDead(context.Background(), pipeline, topic, id); err != nil {
		return err
	}
	s.logger.Info("deleted dead event", "pipeline", pipeline, "topic", topic, "id", id)
	return nil
}

// withoutExpiry removes the expiry from a stored event, because one requeued by hand must be
// processed. A body that cannot be decoded stays as it is.
func withoutExpiry(body []byte) []byte {
	envelope, err := decodeEventEnvelope(body)
	if err != nil || envelope.Metadata[eventExpiresKey] == "" {
		return body
	}
	delete(envelope.Metadata, eventExpiresKey)
	rewritten, err := encodeEventEnvelope(envelope)
	if err != nil {
		return body
	}
	return rewritten
}

package bridge

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/config"
)

func openSupervisorBroker(cfg *config.BrokerConfig, pipelines []config.ResolvedPipeline, logger *slog.Logger) (*broker.Broker, error) {
	options := broker.Options{
		Path: cfg.Path, SyncInterval: 200 * time.Millisecond, MaxPending: cfg.MaxPending, Logger: logger,
	}
	if cfg.SyncInterval != nil {
		options.SyncInterval = *cfg.SyncInterval
	}
	subscriptions, err := internalSubscriptions(pipelines)
	if err != nil {
		return nil, err
	}
	options.Subscriptions = subscriptions

	ctx := context.Background()
	value, err := broker.Open(ctx, options)
	if err != nil {
		return nil, fmt.Errorf("open broker: %w", err)
	}
	queues, err := value.UnsubscribedQueues(ctx)
	if err != nil {
		logger.Warn("failed to list unsubscribed broker queues", "error", err)
	} else if len(queues) > 0 {
		logger.Warn("broker has queues without subscriptions", "queues", queues)
	}
	return value, nil
}

func internalSubscriptions(pipelines []config.ResolvedPipeline) ([]broker.Subscription, error) {
	var subscriptions []broker.Subscription
	for _, pipeline := range pipelines {
		source := pipeline.Config.Source
		if source.Type != internalSourceType {
			continue
		}
		internal, err := config.ParseInternalOptions(source.Options)
		if err != nil {
			return nil, pipelineError(pipeline.Name, fmt.Errorf("internal source: %w", err))
		}
		subscriptions = append(subscriptions, broker.Subscription{
			Pipeline: pipeline.Name, Topic: internal.Topic, MaxDeliveries: internal.MaxDeliveries,
			RetryDelay: internal.RetryDelay, MaxRetryDelay: internal.MaxRetryDelay,
		})
	}
	return subscriptions, nil
}

func (s *Supervisor) buildPipeline(pipeline config.ResolvedPipeline, logger *slog.Logger, store *dedupStore) (*EventsBridge, error) {
	var options []bridgeOption
	if s.broker != nil {
		options = append(options, withBroker(s.broker), func(bridge *EventsBridge) {
			bridge.pipeline = pipeline.Name
		})
	}
	return s.buildBridge(pipeline.Config, logger, s.components, store, options...)
}

// deregisterStats removes the broker statistics reader. It runs after the observability
// shutdown, so that the final export still includes the figures of the closed broker.
func (s *Supervisor) deregisterStats() {
	if s.deregisterBrokerStats != nil {
		s.deregisterBrokerStats()
		s.deregisterBrokerStats = nil
	}
}

func (s *Supervisor) closeBroker() error {
	if s.broker == nil {
		return nil
	}
	if err := s.broker.Close(); err != nil {
		return fmt.Errorf("close broker: %w", err)
	}
	return nil
}

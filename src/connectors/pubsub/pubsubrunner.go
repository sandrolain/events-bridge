package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"google.golang.org/api/option"
)

type RunnerConfig struct {
	ProjectID           string        `mapstructure:"projectId" validate:"required"`
	Topic               string        `mapstructure:"topic" validate:"required"`
	CredentialsFile     string        `mapstructure:"credentialsFile"`                                            // Path to service account JSON file
	UseWorkloadIdentity bool          `mapstructure:"useWorkloadIdentity"`                                        // Use Workload Identity instead of credentials file
	PublishTimeout      time.Duration `mapstructure:"publishTimeout" default:"10s" validate:"gt=0"`               // Timeout for publish operations
	MaxMessageBytes     int64         `mapstructure:"maxMessageBytes" default:"10485760" validate:"max=10485760"` // Max message size (10MB default, GCP limit)
}

func NewRunnerConfig() any {
	return new(RunnerConfig)
}

// NewRunner creates a PubSub runner from options map.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	// Validate project ID format
	if err := validateProjectID(cfg.ProjectID); err != nil {
		return nil, fmt.Errorf("project ID validation failed: %w", err)
	}

	// Validate topic name format
	if err := validateTopicName(cfg.Topic); err != nil {
		return nil, fmt.Errorf("topic name validation failed: %w", err)
	}

	// Set defaults
	if cfg.PublishTimeout == 0 {
		cfg.PublishTimeout = 10 * time.Second
	}
	if cfg.MaxMessageBytes == 0 {
		cfg.MaxMessageBytes = 10485760 // 10MB default
	}
	if cfg.MaxMessageBytes > 10485760 {
		return nil, fmt.Errorf("maxMessageBytes exceeds GCP limit: %d (max 10485760)", cfg.MaxMessageBytes)
	}

	ctx := context.Background()

	// Create client with appropriate credentials
	var opts []option.ClientOption
	if cfg.CredentialsFile != "" {
		slog.Info("PubSub runner using credentials file", "file", cfg.CredentialsFile)
		jsonData, readErr := os.ReadFile(cfg.CredentialsFile)
		if readErr != nil {
			return nil, fmt.Errorf("error reading credentials file: %w", readErr)
		}
		opts = append(opts, option.WithCredentialsJSON(jsonData)) //nolint:staticcheck // WithCredentialsJSON is the non-file alternative; accepted deprecation
	} else if cfg.UseWorkloadIdentity {
		slog.Info("PubSub runner using Workload Identity")
		// Workload Identity uses Application Default Credentials
	} else {
		slog.Info("PubSub runner using Application Default Credentials")
	}

	client, err := pubsub.NewClient(ctx, cfg.ProjectID, opts...)
	if err != nil {
		return nil, fmt.Errorf("error creating PubSub client: %w", err)
	}
	publisher := client.Publisher(cfg.Topic)

	l := slog.Default().With("context", "PubSub Runner")
	l.Info("PubSub runner connected",
		"projectID", cfg.ProjectID,
		"topic", cfg.Topic,
		"maxMessageBytes", cfg.MaxMessageBytes)

	return &PubSubRunner{
		cfg:       cfg,
		slog:      l,
		client:    client,
		publisher: publisher,
	}, nil
}

type PubSubRunner struct {
	cfg       *RunnerConfig
	slog      *slog.Logger
	client    *pubsub.Client
	publisher *pubsub.Publisher
	stopCh    chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func (*PubSubRunner) TracePropagationSupported() bool { return true }

func (t *PubSubRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(parent)
	if err := parent.Err(); err != nil {
		return err
	}

	data, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("error getting data: %w", err)
	}

	// Validate message size
	if int64(len(data)) > t.cfg.MaxMessageBytes {
		return fmt.Errorf("message size %d exceeds maximum %d", len(data), t.cfg.MaxMessageBytes)
	}

	meta, err := msg.GetMetadata()
	if err != nil {
		return fmt.Errorf("error getting metadata: %w", err)
	}

	// Get metadata and convert to PubSub attributes
	attributes := common.CopyMap(meta, nil)
	for key, value := range message.W3CTraceHeaders(parent) {
		attributes[key] = value
	}

	ctx, cancel := context.WithTimeout(parent, t.cfg.PublishTimeout)
	defer cancel()

	result := t.publisher.Publish(ctx, &pubsub.Message{
		Data:       data,
		Attributes: attributes,
	})
	_, err = result.Get(ctx)
	if err != nil {
		return fmt.Errorf("error publishing to PubSub: %w", err)
	}
	logger.Debug("PubSub message published", "topic", t.cfg.Topic, "size", len(data))
	return nil
}

func (t *PubSubRunner) Close() error {
	t.closeOnce.Do(func() {
		if t.stopCh != nil {
			close(t.stopCh)
		}
		if t.publisher != nil {
			t.publisher.Stop()
		}
		if t.client != nil {
			t.closeErr = t.client.Close()
		}
	})
	return t.closeErr
}

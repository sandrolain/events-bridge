package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"log/slog"
	"sync"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

// RunnerConfig defines the configuration for an MQTT runner connector.
type RunnerConfig struct {
	// Address is the MQTT broker address (host:port).
	// Example: "localhost:1883" for plain TCP, "localhost:8883" for TLS.
	Address string `mapstructure:"address" validate:"required"`

	// Topic is the default MQTT topic to publish to.
	// Can be overridden by TopicFromMetadataKey.
	Topic string `mapstructure:"topic" validate:"required"`

	// ClientID is the MQTT client identifier.
	// If empty, a cryptographically secure random ID will be generated.
	ClientID string `mapstructure:"clientId"`

	// QoS is the Quality of Service level for publishing (0, 1, or 2).
	// 0 = At most once (fire and forget). The runner fails the event while the connection is down,
	//     but a loss during transmission is still possible.
	// 1 = At least once (acknowledged delivery)
	// 2 = Exactly once (assured delivery)
	// Default: 0
	QoS int `mapstructure:"qos" default:"0" validate:"min=0,max=2"`

	// TopicFromMetadataKey is the metadata key to read the topic from.
	// If the key exists in message metadata, its value will be used as the topic.
	// Otherwise, the default Topic will be used.
	TopicFromMetadataKey string `mapstructure:"topicFromMetadataKey"`

	// Retained determines whether messages should be retained by the broker.
	// Retained messages are delivered to new subscribers immediately.
	// Default: false
	Retained bool `mapstructure:"retained" default:"false"`

	// Username for MQTT broker authentication.
	// Leave empty if authentication is not required.
	Username string `mapstructure:"username"`

	// Password for MQTT broker authentication.
	// Leave empty if authentication is not required.
	// WARNING: Consider using environment variables or secret managers for production.
	Password string `mapstructure:"password"` //nolint:gosec // user-configured credential field

	// TLS holds TLS/SSL configuration for secure connections.
	TLS *tlsconfig.Config `mapstructure:"tls"`

	// KeepAlive is the keep alive interval in seconds.
	// The client will send PINGREQ messages to keep the connection alive.
	// Default: 60 seconds
	KeepAlive int `mapstructure:"keepAlive" default:"60" validate:"min=0"`

	// CleanSession determines whether to start a clean session.
	// true = Broker will discard any previous session for this client
	// false = Broker will resume previous session if available
	// Default: true
	CleanSession bool `mapstructure:"cleanSession" default:"true"`

	// Timeout limits the publication of one event, including the broker acknowledgement.
	Timeout time.Duration `mapstructure:"timeout" default:"5s" validate:"gt=0"`
}

func NewRunnerConfig() any {
	return new(RunnerConfig)
}

// NewRunner creates an MQTT runner from options map.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	useTLS := tlsconfig.IsEnabled(cfg.TLS)
	protocol := "tcp"
	if useTLS {
		protocol = "ssl"
	}

	// Build broker URL
	brokerURL := fmt.Sprintf("%s://%s", protocol, cfg.Address)
	copts := mqtt.NewClientOptions().AddBroker(brokerURL)

	// Generate or use provided client ID
	clientID := cfg.ClientID
	if clientID == "" {
		var err error
		clientID, err = generateRunnerSecureClientID()
		if err != nil {
			return nil, err
		}
	}
	copts.SetClientID(clientID)

	// Configure authentication
	if cfg.Username != "" {
		copts.SetUsername(cfg.Username)
		// Resolve password secret
		resolvedPassword, err := secrets.Resolve(cfg.Password)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve password: %w", err)
		}
		copts.SetPassword(resolvedPassword)
	}

	// Configure TLS
	if useTLS {
		tlsConfig, err := tlsconfig.BuildClientConfigIfEnabled(cfg.TLS)
		if err != nil {
			return nil, err
		}
		copts.SetTLSConfig(tlsConfig)
	}

	// Configure connection options
	copts.SetCleanSession(cfg.CleanSession)
	copts.SetKeepAlive(time.Duration(cfg.KeepAlive) * time.Second)
	copts.SetAutoReconnect(true)
	copts.SetConnectRetry(true)
	copts.SetConnectRetryInterval(2 * time.Second)

	connectError := recordConnectErrors(copts)
	client := mqtt.NewClient(copts)
	if err := connect(context.Background(), client, connectTimeout, connectError); err != nil {
		return nil, err
	}

	return &MQTTRunner{
		cfg:    cfg,
		slog:   slog.Default(),
		client: client,
	}, nil
}

// generateRunnerSecureClientID creates a cryptographically secure random client ID for runners.
func generateRunnerSecureClientID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("failed to generate random client ID: %w", err)
	}
	return "events-bridge-runner-" + hex.EncodeToString(bytes), nil
}

type MQTTRunner struct {
	cfg       *RunnerConfig
	slog      *slog.Logger
	client    mqtt.Client
	stopCh    chan struct{}
	closeOnce sync.Once
}

// errMQTTConnectionNotOpen is returned for a QoS 0 event published while the connection is down.
var errMQTTConnectionNotOpen = errors.New("MQTT connection is not open; the QoS 0 event was not published")

func mqttQoS(value int) byte {
	switch value {
	case 1:
		return 1
	case 2:
		return 2
	default:
		return 0
	}
}

func (t *MQTTRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	data, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("error getting data: %w", err)
	}

	topic := t.cfg.Topic
	topic = message.ResolveFromMetadata(msg, t.cfg.TopicFromMetadataKey, topic)

	qos := mqttQoS(t.cfg.QoS)
	// QoS 0 messages are not stored by the client, so a publish while it reconnects is dropped
	// without an error. Fail instead, so the event is retried.
	if qos == 0 && !t.client.IsConnectionOpen() {
		return errMQTTConnectionNotOpen
	}

	retained := t.cfg.Retained

	logger.Debug("publishing MQTT message",
		"topic", topic,
		"qos", qos,
		"retained", retained,
		"bodysize", len(data),
	)

	if t.cfg.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.cfg.Timeout)
		defer cancel()
	}
	token := t.client.Publish(topic, qos, retained, data)
	select {
	case <-ctx.Done():
		return fmt.Errorf("error publishing to MQTT: %w", ctx.Err())
	case <-token.Done():
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if token.Error() != nil {
		return fmt.Errorf("error publishing to MQTT: %w", token.Error())
	}

	logger.Debug("MQTT message published", "topic", topic)

	return nil
}

func (t *MQTTRunner) Close() error {
	t.closeOnce.Do(func() {
		if t.stopCh != nil {
			close(t.stopCh)
		}
		if t.client != nil && t.client.IsConnected() {
			t.client.Disconnect(250)
		}
	})
	return nil
}

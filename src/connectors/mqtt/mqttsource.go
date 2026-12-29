package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

// SourceConfig defines the configuration for an MQTT source connector.
type SourceConfig struct {
	// Address is the MQTT broker address (host:port).
	// Example: "localhost:1883" for plain TCP, "localhost:8883" for TLS.
	Address string `mapstructure:"address" validate:"required"`

	// Topic is the MQTT topic to subscribe to.
	// Supports MQTT wildcards: + (single level), # (multi-level).
	Topic string `mapstructure:"topic" validate:"required"`

	// ClientID is the MQTT client identifier.
	// If empty, a cryptographically secure random ID will be generated.
	ClientID string `mapstructure:"clientId"`

	// ConsumerGroup enables shared subscriptions for load balancing.
	// When set, the topic will be prefixed with $share/{consumerGroup}/.
	ConsumerGroup string `mapstructure:"consumerGroup"`

	// QoS is the Quality of Service level for subscription (0, 1, or 2).
	// 0 = At most once (fire and forget)
	// 1 = At least once (acknowledged delivery)
	// 2 = Exactly once (assured delivery)
	// Default: 0
	QoS int `mapstructure:"qos" default:"0" validate:"min=0,max=2"`

	// CleanSession determines whether to start a clean session.
	// true = Broker will discard any previous session for this client
	// false = Broker will resume previous session if available
	// Default: true
	CleanSession bool `mapstructure:"cleanSession" default:"true"`

	// KeepAlive is the keep alive interval in seconds.
	// The client will send PINGREQ messages to keep the connection alive.
	// Default: 60 seconds
	KeepAlive int `mapstructure:"keepAlive" default:"60" validate:"min=0"`

	// Username for MQTT broker authentication.
	// Leave empty if authentication is not required.
	Username string `mapstructure:"username"`

	// Password for MQTT broker authentication.
	// Leave empty if authentication is not required.
	// WARNING: Consider using environment variables or secret managers for production.
	Password string `mapstructure:"password"` //nolint:gosec // user-configured credential field

	// TLS holds TLS/SSL configuration for secure connections.
	TLS *tlsconfig.Config `mapstructure:"tls"`

	// MessageTimeout is the maximum time to wait for message Ack/Nak.
	// Default: 10 seconds
	MessageTimeout time.Duration `mapstructure:"messageTimeout" default:"10s"`

	// JWT authentication configuration (optional)
	JWT *jwtauth.Config `mapstructure:"jwt" default:"{}"`
}

type MQTTSource struct {
	connectors.FaultGuard
	cfg      *SourceConfig
	slog     *slog.Logger
	c        chan *message.RunnerMessage
	client   mqtt.Client
	jwtAuth  *jwtauth.Authenticator
	stop     chan struct{}
	stopOnce sync.Once
}

func NewSourceConfig() any {
	return new(SourceConfig)
}

// NewSource creates the MQTT source from options map.
func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	logger := slog.Default().With("context", "MQTT Source")

	// Initialize JWT authenticator if enabled
	jwtAuth, err := jwtauth.NewAuthenticator(cfg.JWT, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create JWT authenticator: %w", err)
	}

	return &MQTTSource{
		cfg:     cfg,
		slog:    logger,
		jwtAuth: jwtAuth,
		stop:    make(chan struct{}),
	}, nil
}

// generateSecureClientID creates a cryptographically secure random client ID.
func generateSecureClientID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("failed to generate random client ID: %w", err)
	}
	return "events-bridge-" + hex.EncodeToString(bytes), nil
}

func (s *MQTTSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true}
}

func (s *MQTTSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.slog = connectors.LoggerFromContext(ctx)
	s.c = make(chan *message.RunnerMessage, buffer)

	useTLS := tlsconfig.IsEnabled(s.cfg.TLS)
	protocol := "tcp"
	if useTLS {
		protocol = "ssl"
	}

	s.slog.Info("starting MQTT source",
		"address", s.cfg.Address,
		"topic", s.cfg.Topic,
		"consumerGroup", s.cfg.ConsumerGroup,
		"qos", s.cfg.QoS,
		"tls", useTLS,
	)

	// Build broker URL
	brokerURL := fmt.Sprintf("%s://%s", protocol, s.cfg.Address)
	opts := mqtt.NewClientOptions().AddBroker(brokerURL)

	// Generate or use provided client ID
	clientID := s.cfg.ClientID
	if clientID == "" {
		var err error
		clientID, err = generateSecureClientID()
		if err != nil {
			return nil, err
		}
	}
	opts.SetClientID(clientID)

	// Configure authentication
	if s.cfg.Username != "" {
		opts.SetUsername(s.cfg.Username)
		// Resolve password secret
		resolvedPassword, err := secrets.Resolve(s.cfg.Password)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve password: %w", err)
		}
		opts.SetPassword(resolvedPassword)
	}

	// Configure TLS
	if useTLS {
		tlsConfig, err := tlsconfig.BuildClientConfigIfEnabled(s.cfg.TLS)
		if err != nil {
			return nil, err
		}
		opts.SetTLSConfig(tlsConfig)
	}

	// Configure connection options
	opts.SetCleanSession(s.cfg.CleanSession)
	opts.SetAutoAckDisabled(true)
	if s.cfg.QoS > 0 && (s.cfg.CleanSession || s.cfg.ClientID == "") {
		s.slog.Warn("failed MQTT messages will not be redelivered without a persistent session and fixed client ID")
	}
	opts.SetKeepAlive(time.Duration(s.cfg.KeepAlive) * time.Second)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(2 * time.Second)

	// A resumed session can deliver before SUBACK; release Produce before the
	// ordered handler blocks waiting for a consumer or settlement.
	messageReceived := make(chan struct{})
	var receivedOnce sync.Once
	handler := func(_ mqtt.Client, msg mqtt.Message) {
		defer s.Recover("MQTT subscription callback")
		receivedOnce.Do(func() { close(messageReceived) })
		s.handleMessage(ctx, msg)
	}

	opts.SetDefaultPublishHandler(func(_ mqtt.Client, msg mqtt.Message) {
		defer s.Recover("MQTT default publish callback")
		s.slog.Warn("acknowledging MQTT message outside configured topic filter", "topic", msg.Topic())
		msg.Ack()
	})

	topic := s.cfg.Topic
	if s.cfg.ConsumerGroup != "" {
		topic = fmt.Sprintf("$share/%s/%s", s.cfg.ConsumerGroup, topic)
	}
	qos := mqttQoS(s.cfg.QoS)

	// The broker forgets the subscription of a clean session, and of any session it did not store.
	var connected atomic.Bool
	opts.SetOnConnectHandler(func(client mqtt.Client) {
		defer s.Recover("MQTT connect callback")
		if !connected.Swap(true) {
			return // Produce subscribes on the first connection
		}
		s.resubscribe(client, topic, qos, handler)
	})
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		s.slog.Warn("MQTT connection lost, reconnecting", "error", err)
	})

	// Create and connect client
	client := mqtt.NewClient(opts)
	// Register the same route Subscribe will, or each message is handled twice.
	client.AddRoute(routeFilter(topic), handler)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
	}
	s.client = client

	// Build topic with consumer group if specified
	s.slog.Info("subscribing to topic", "topic", topic, "qos", s.cfg.QoS)

	token := client.Subscribe(topic, qos, handler)
	if err := s.waitForSubscription(token, messageReceived); err != nil {
		return nil, err
	}

	return s.c, nil
}

// resubscribe renews the subscription after a reconnection. A refused subscription is a fault,
// because the source would stay connected without receiving anything.
func (s *MQTTSource) resubscribe(client mqtt.Client, topic string, qos byte, handler mqtt.MessageHandler) {
	token := client.Subscribe(topic, qos, handler)
	select {
	case <-token.Done():
	case <-s.stop:
		return
	}
	err := token.Error()
	switch {
	case err == nil:
		s.slog.Info("MQTT subscription renewed", "topic", topic)
	case !client.IsConnectionOpen():
		s.slog.Warn("MQTT connection lost while subscribing", "error", err) // the next connection subscribes again
	default:
		s.slog.Error("failed to renew the MQTT subscription", "topic", topic, "error", err)
		s.Fail("MQTT subscription", err)
	}
}

// routeFilter returns the filter paho routes on for a subscription topic:
// Subscribe strips the shared and queue subscription prefixes.
func routeFilter(topic string) string {
	if strings.HasPrefix(topic, "$share/") {
		topic = strings.Join(strings.Split(topic, "/")[2:], "/")
	}
	return strings.TrimPrefix(topic, "$queue/")
}

func (s *MQTTSource) handleMessage(ctx context.Context, msg mqtt.Message) {
	defer s.Recover("MQTT message callback")
	// Extract metadata
	metadata := map[string]string{"topic": msg.Topic()}

	// Validate JWT if configured
	if s.jwtAuth != nil {
		authResult := s.jwtAuth.Authenticate(metadata)
		if !authResult.Verified {
			s.slog.Warn("JWT validation failed, rejecting message",
				"topic", msg.Topic(),
				"error", authResult.Error)
			msg.Ack()
			return
		}
		// Use enriched metadata with JWT claims
		for k, v := range authResult.Metadata {
			metadata[k] = v
		}
	}

	done := make(chan message.ResponseStatus, 1)
	select {
	case s.c <- message.NewRunnerMessage(&MQTTMessage{
		orig:      msg,
		done:      done,
		metadata:  metadata,
		sensitive: s.sensitiveMetadataKeys(),
	}):
	case <-s.stop:
		return
	case <-ctx.Done():
		return
	}
	// Wait for Ack/Nak or timeout
	select {
	case <-done:
		// Ack/Nak received, no need to respond to MQTT
	case <-time.After(s.cfg.MessageTimeout):
		// Timeout, ignore
	case <-s.stop:
	case <-ctx.Done():
	}
}

// sensitiveMetadataKeys returns the configured credential metadata names, which is the JWT token
// metadata key.
func (s *MQTTSource) sensitiveMetadataKeys() []string {
	if s.cfg.JWT.IsEnabled() && s.cfg.JWT.TokenMetadataKey != "" {
		return []string{s.cfg.JWT.TokenMetadataKey}
	}
	return nil
}

func (s *MQTTSource) waitForSubscription(token mqtt.Token, messageReceived <-chan struct{}) error {
	select {
	case <-token.Done():
		if err := token.Error(); err != nil {
			return fmt.Errorf("failed to subscribe to topic: %w", err)
		}
	case <-messageReceived:
		go func() {
			defer s.Recover("MQTT subscription watcher")
			<-token.Done()
			if err := token.Error(); err != nil {
				s.slog.Error("failed to subscribe to topic", "error", err)
			}
		}()
	}

	return nil
}

func (s *MQTTSource) Close() error {
	s.stopOnce.Do(func() {
		if s.stop != nil {
			close(s.stop)
		}
	})
	if s.jwtAuth != nil {
		if err := s.jwtAuth.Close(); err != nil {
			s.slog.Warn("failed to close JWT authenticator", "error", err)
		}
	}
	if s.client != nil && s.client.IsConnected() {
		s.client.Disconnect(250)
	}
	return nil
}

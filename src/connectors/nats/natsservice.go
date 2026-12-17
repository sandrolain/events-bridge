package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
)

// ServiceConfig configures access to a NATS JetStream key-value bucket.
type ServiceConfig struct {
	Address  string            `mapstructure:"address" validate:"required"`
	Username string            `mapstructure:"username"`
	Password string            `mapstructure:"password"` //nolint:gosec // user-configured credential field
	TLS      *tlsconfig.Config `mapstructure:"tls"`
	Bucket   string            `mapstructure:"bucket" validate:"required"`
	Timeout  time.Duration     `mapstructure:"timeout" default:"5s" validate:"gt=0"`
}

type NATSService struct {
	conn    *nats.Conn
	kv      jetstream.KeyValue
	timeout time.Duration
}

var _ connectors.Service = (*NATSService)(nil)
var _ connectors.KeyValueReader = (*NATSService)(nil)
var _ connectors.KeyValueWriter = (*NATSService)(nil)

func NewServiceConfig() any { return new(ServiceConfig) }

func NewService(anyCfg any) (connectors.Service, error) {
	cfg, ok := anyCfg.(*ServiceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	// These are the runner's reconnect defaults. The shared option builder also
	// keeps password resolution and TLS handling identical to the NATS runner.
	runnerCfg := &RunnerConfig{
		Address: cfg.Address, Username: cfg.Username, Password: cfg.Password,
		TLS: cfg.TLS, MaxReconnects: 60, ReconnectWait: 10 * time.Second,
	}
	opts, err := buildRunnerConnectionOptions(runnerCfg, slog.Default().With("context", "NATS Service"))
	if err != nil {
		return nil, fmt.Errorf("build NATS service connection options: %w", err)
	}
	conn, err := nats.Connect(cfg.Address, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect NATS service: %w", err)
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("create NATS service JetStream client: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()
	kv, err := js.KeyValue(ctx, cfg.Bucket)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("open NATS service KV bucket %q: %w", cfg.Bucket, err)
	}
	return &NATSService{conn: conn, kv: kv, timeout: cfg.Timeout}, nil
}

func (s *NATSService) Get(parent context.Context, key string) ([]byte, bool, error) {
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	entry, err := s.kv.Get(ctx, key)
	if err == jetstream.ErrKeyNotFound || err == jetstream.ErrKeyDeleted {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("get NATS service key: %w", err)
	}
	return entry.Value(), true, nil
}

func (s *NATSService) Set(parent context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl > 0 {
		return fmt.Errorf("ttl is not supported by the NATS KV service")
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	if _, err := s.kv.Put(ctx, key, value); err != nil {
		return fmt.Errorf("set NATS service key: %w", err)
	}
	return nil
}

func (s *NATSService) Delete(parent context.Context, key string) error {
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	if err := s.kv.Delete(ctx, key); err != nil && err != jetstream.ErrKeyNotFound && err != jetstream.ErrKeyDeleted {
		return fmt.Errorf("delete NATS service key: %w", err)
	}
	return nil
}

func (s *NATSService) Close() error {
	if s.conn != nil {
		s.conn.Close()
	}
	return nil
}

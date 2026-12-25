package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const defaultStreamDataKey = "data"

func NewStreamSource(cfg *SourceConfig) (connectors.Source, error) {
	// Validate configuration
	if err := validateStreamConfig(cfg); err != nil {
		return nil, fmt.Errorf("invalid stream configuration: %w", err)
	}

	useConsumerGrp := cfg.ConsumerGroup != "" && cfg.ConsumerName != ""
	return &RedisStreamSource{
		config:         cfg,
		slog:           slog.Default().With("context", "RedisStream Source"),
		useConsumerGrp: useConsumerGrp,
	}, nil
}

func validateStreamConfig(cfg *SourceConfig) error {
	// Validate that both ConsumerGroup and ConsumerName are set together or not at all
	if (cfg.ConsumerGroup != "") != (cfg.ConsumerName != "") {
		return fmt.Errorf("ConsumerGroup and ConsumerName must be both set or both empty")
	}
	if cfg.ClaimMinIdle < 0 {
		return fmt.Errorf("claimMinIdle must be non-negative (zero uses the 5m default)")
	}

	// Validate LastID values
	validLastIDs := map[string]bool{
		"0": true, // Start from beginning
		"$": true, // Start from newest
		">": true, // For consumer groups only
		"+": true, // End of stream
		"-": true, // Start of stream
		"":  true, // Empty (will use default)
	}

	if !validLastIDs[cfg.LastID] {
		// Check if it's a valid stream ID format (timestamp-sequence like "1234567890123-0")
		if cfg.LastID != "" && strings.Contains(cfg.LastID, "-") {
			parts := strings.Split(cfg.LastID, "-")
			if len(parts) == 2 && len(parts[0]) >= 10 && len(parts[1]) >= 1 {
				// Simple validation: timestamp part should be at least 10 digits, sequence part at least 1
				// This is a simplified validation - Redis will validate the actual format
				return nil
			}
		}
		return fmt.Errorf("LastID must be one of: '0', '$', '>', '+', '-', or a specific stream ID (format: timestamp-sequence)")
	}

	return nil
}

type RedisStreamSource struct {
	connectors.FaultGuard
	config         *SourceConfig
	slog           *slog.Logger
	c              chan *message.RunnerMessage
	client         *redis.Client
	lastID         string
	useConsumerGrp bool
	ctx            context.Context
	cancel         context.CancelFunc
	mu             sync.Mutex
	claimMu        sync.Mutex
	closed         bool
	inFlight       map[string]struct{}
}

func (s *RedisStreamSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: s.useConsumerGrp}
}

func (s *RedisStreamSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.slog = connectors.LoggerFromContext(ctx)
	s.c = make(chan *message.RunnerMessage, buffer)
	s.ctx, s.cancel = context.WithCancel(ctx)
	if s.config.ClaimMinIdle == 0 {
		s.config.ClaimMinIdle = 5 * time.Minute
	}
	if s.useConsumerGrp {
		s.inFlight = make(map[string]struct{})
	}

	tlsEnabled := s.config.TLS != nil && s.config.TLS.Enabled
	hasAuth := s.config.Username != "" || s.config.Password != ""

	s.slog.Info("starting Redis stream source",
		"address", s.config.Address,
		"stream", s.config.Stream,
		"db", s.config.DB,
		"tls", tlsEnabled,
		"auth", hasAuth,
		"strictValidation", s.config.StrictValidation,
	)

	opts, err := buildRedisStreamOptions(s.config)
	if err != nil {
		return nil, fmt.Errorf("failed to build Redis options: %w", err)
	}

	s.client = redis.NewClient(opts)

	// Test connection
	if err := s.client.Ping(s.ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to ping Redis: %w", err)
	}

	if s.useConsumerGrp {
		if err := s.client.XGroupCreateMkStream(s.ctx, s.config.Stream, s.config.ConsumerGroup, "0").Err(); err != nil {
			s.slog.Debug("consumer group already exists or creation failed", "error", err)
		}
		s.lastID = ">"
	} else {
		// Use configured LastID or default to "$" for newest messages
		s.lastID = s.config.LastID
		if s.lastID == "" {
			s.lastID = "$" // Default to newest messages
		}
	}
	go s.consume()

	return s.c, nil
}

// buildRedisStreamOptions creates Redis client options for stream source
func buildRedisStreamOptions(cfg *SourceConfig) (*redis.Options, error) {
	opts := &redis.Options{
		Addr: cfg.Address,
		DB:   cfg.DB,
	}

	// Add authentication if provided
	if cfg.Username != "" {
		opts.Username = cfg.Username
	}
	if cfg.Password != "" {
		// Resolve password secret
		resolvedPassword, err := secrets.Resolve(cfg.Password)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve password: %w", err)
		}
		opts.Password = resolvedPassword
	}

	// Add TLS if configured
	tlsConf, err := buildRedisTLSConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("failed to build TLS config: %w", err)
	}
	if tlsConf != nil {
		opts.TLSConfig = tlsConf
	}

	return opts, nil
}

func (s *RedisStreamSource) consume() {
	defer s.Recover("Redis stream consumer")
	stream := s.config.Stream
	dataKey := s.config.StreamDataKey
	if dataKey == "" {
		dataKey = defaultStreamDataKey // Default data key
	}

	if s.useConsumerGrp {
		if err := s.readOwnPending(stream, dataKey); err != nil && s.ctx.Err() == nil {
			s.slog.Error("error reading own pending messages", "err", err)
		}
	}
	ticker := time.NewTicker(s.config.ClaimMinIdle)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			s.slog.Info("Redis stream consumer stopped due to context cancellation")
			close(s.c)
			return
		default:
		}

		select {
		case <-ticker.C:
			if s.useConsumerGrp {
				if err := s.claimPending(stream, dataKey); err != nil && s.ctx.Err() == nil {
					s.slog.Error("error reclaiming Redis stream messages", "err", err)
				}
			}
		default:
		}
		if err := s.readAndProcessMessages(stream, dataKey); err != nil {
			// Check if context was cancelled during error
			if s.ctx.Err() != nil {
				s.slog.Info("Redis stream consumer stopped due to context cancellation")
				close(s.c)
				return
			}
			s.slog.Error("error reading from Redis stream", "err", err)
			select {
			case <-s.ctx.Done():
				close(s.c)
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}

func (s *RedisStreamSource) readOwnPending(stream, key string) error {
	start := "0"
	for {
		r, e := s.client.XReadGroup(s.ctx, &redis.XReadGroupArgs{Group: s.config.ConsumerGroup, Consumer: s.config.ConsumerName, Streams: []string{stream, start}, Count: 100}).Result()
		if e == redis.Nil {
			return nil
		}
		if e != nil {
			return e
		}
		if len(r) == 0 || len(r[0].Messages) == 0 {
			return nil
		}
		for _, m := range r[0].Messages {
			if e = s.dispatch(m, key); e != nil {
				return e
			}
			start = m.ID
		}
	}
}
func (s *RedisStreamSource) claimPending(stream, key string) error {
	cursor := "0-0"
	for {
		s.claimMu.Lock()
		ms, n, e := s.client.XAutoClaim(s.ctx, &redis.XAutoClaimArgs{Stream: stream, Group: s.config.ConsumerGroup, MinIdle: s.config.ClaimMinIdle, Start: cursor, Count: 100}).Result()
		s.mu.Lock()
		inFlight := make(map[string]struct{}, len(ms))
		for _, m := range ms {
			if _, ok := s.inFlight[m.ID]; ok {
				inFlight[m.ID] = struct{}{}
			}
		}
		s.mu.Unlock()
		s.claimMu.Unlock()
		if e != nil {
			return e
		}
		for _, m := range ms {
			if _, ok := inFlight[m.ID]; ok {
				continue
			}
			if e = s.dispatch(m, key); e != nil {
				return e
			}
		}
		if n == "0-0" || n == cursor {
			return nil
		}
		cursor = n
	}
}
func (s *RedisStreamSource) dispatch(x redis.XMessage, key string) error {
	if len(x.Values) == 0 {
		s.slog.Warn("acknowledging pending Redis stream entry with no fields", "id", x.ID)
		return s.client.XAck(s.ctx, s.config.Stream, s.config.ConsumerGroup, x.ID).Err()
	}
	s.mu.Lock()
	if _, ok := s.inFlight[x.ID]; ok {
		s.mu.Unlock()
		return nil
	}
	s.inFlight[x.ID] = struct{}{}
	s.mu.Unlock()
	ack := func() error {
		s.claimMu.Lock()
		defer s.claimMu.Unlock()
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return fmt.Errorf("source closed")
		}
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), 2*time.Second)
		defer cancel()
		e := s.client.XAck(ctx, s.config.Stream, s.config.ConsumerGroup, x.ID).Err()
		s.mu.Lock()
		delete(s.inFlight, x.ID)
		s.mu.Unlock()
		return e
	}
	nak := func() error { s.mu.Lock(); defer s.mu.Unlock(); delete(s.inFlight, x.ID); return nil }
	m := &RedisStreamMessage{msg: x, dataKey: key, ack: ack, nak: nak}
	select {
	case s.c <- message.NewRunnerMessage(m):
		return nil
	case <-s.ctx.Done():
		s.mu.Lock()
		delete(s.inFlight, x.ID)
		s.mu.Unlock()
		return s.ctx.Err()
	}
}

func (s *RedisStreamSource) readAndProcessMessages(stream, dataKey string) error {
	var res []redis.XStream
	var err error

	if s.useConsumerGrp {
		res, err = s.client.XReadGroup(s.ctx, &redis.XReadGroupArgs{
			Group:    s.config.ConsumerGroup,
			Consumer: s.config.ConsumerName,
			Streams:  []string{stream, s.lastID},
			Count:    1,
			Block:    100 * time.Millisecond, // Short block time for better cancellation response
			NoAck:    false,
		}).Result()
	} else {
		res, err = s.client.XRead(s.ctx, &redis.XReadArgs{
			Streams: []string{stream, s.lastID},
			Count:   1,
			Block:   100 * time.Millisecond, // Short block time for better cancellation response
		}).Result()
	}

	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return err
	}

	for _, xstream := range res {
		for _, xmsg := range xstream.Messages {
			if s.useConsumerGrp {
				if err := s.dispatch(xmsg, dataKey); err != nil {
					return err
				}
				continue
			}
			m := &RedisStreamMessage{msg: xmsg, dataKey: dataKey}

			select {
			case s.c <- message.NewRunnerMessage(m):
				if !s.useConsumerGrp {
					s.lastID = xmsg.ID
				}
			case <-s.ctx.Done():
				return s.ctx.Err()
			}
		}
	}
	return nil
}

func (s *RedisStreamSource) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	// Cancel the context to stop the consumer goroutine
	if s.cancel != nil {
		s.cancel()
	}

	// Close the Redis client
	if s.client != nil {
		if err := s.client.Close(); err != nil {
			return fmt.Errorf("error closing Redis client: %w", err)
		}
	}
	return nil
}

// StableEventID marks GetID as usable for deduplication.
func (*RedisStreamSource) StableEventID() {}

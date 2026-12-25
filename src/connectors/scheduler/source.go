package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	overlapSkip       = "skip"
	overlapConcurrent = "concurrent"
	overlapQueue      = "queue"
)

type SourceConfig struct {
	Schedule      string            `mapstructure:"schedule" validate:"required"`
	WithSeconds   bool              `mapstructure:"withSeconds" default:"false"`
	Timezone      string            `mapstructure:"timezone" default:"UTC" validate:"required"`
	Overlap       string            `mapstructure:"overlap" default:"skip" validate:"oneof=skip concurrent queue"`
	MaxConcurrent int               `mapstructure:"maxConcurrent" default:"1" validate:"gt=0"`
	RunOnStart    bool              `mapstructure:"runOnStart" default:"false"`
	RunTimeout    time.Duration     `mapstructure:"runTimeout" default:"5m" validate:"gt=0"`
	Payload       string            `mapstructure:"payload"`
	Metadata      map[string]string `mapstructure:"metadata"`
}

func NewSourceConfig() any { return new(SourceConfig) }

func NewSource(value any) (connectors.Source, error) {
	cfg, ok := value.(*SourceConfig)
	if !ok || cfg == nil {
		return nil, fmt.Errorf("invalid config type: %T", value)
	}
	return newSource(cfg, clockwork.NewRealClock())
}

type schedulerSource struct {
	connectors.FaultGuard
	cfg             SourceConfig
	clock           clockwork.Clock
	mu              sync.Mutex
	logger          *slog.Logger
	started, closed bool
	channel         chan *message.RunnerMessage
	scheduler       gocron.Scheduler
	timers          map[uint64]clockwork.Timer
	inflight        int
	pending         bool
	pendingAt       time.Time
	sequence        uint64
	closeDone       chan struct{}
	closeErr        error
	job             gocron.Job
	onTick          func()
}

func newSource(cfg *SourceConfig, clock clockwork.Clock) (*schedulerSource, error) {
	if cfg == nil {
		return nil, errors.New("scheduler config is nil")
	}
	if cfg.Schedule == "" {
		return nil, errors.New("schedule is required")
	}
	if strings.HasPrefix(cfg.Schedule, "CRON_TZ=") || strings.HasPrefix(cfg.Schedule, "TZ=") {
		return nil, errors.New("schedule timezone prefixes are unsupported; use the timezone option")
	}
	if cfg.Timezone == "" {
		cfg.Timezone = "UTC"
	}
	if cfg.Overlap == "" {
		cfg.Overlap = overlapSkip
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = 1
	}
	if cfg.RunTimeout == 0 {
		cfg.RunTimeout = 5 * time.Minute
	}
	if cfg.Overlap != overlapSkip && cfg.Overlap != overlapConcurrent && cfg.Overlap != overlapQueue {
		return nil, fmt.Errorf("invalid overlap policy %q", cfg.Overlap)
	}
	if cfg.MaxConcurrent < 1 || cfg.RunTimeout <= 0 {
		return nil, errors.New("maxConcurrent and runTimeout must be positive")
	}
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		return nil, fmt.Errorf("invalid timezone: %w", err)
	}
	if clock == nil {
		clock = clockwork.NewRealClock()
	}
	s := &schedulerSource{cfg: *cfg, clock: clock, timers: make(map[uint64]clockwork.Timer), closeDone: make(chan struct{})}
	s.cfg.Metadata = clone(cfg.Metadata)
	sch, err := gocron.NewScheduler(gocron.WithClock(clock), gocron.WithLocation(loc))
	if err != nil {
		return nil, err
	}
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				err = fmt.Errorf("invalid schedule: parser panic: %v", recovered)
			}
		}()
		s.job, err = sch.NewJob(gocron.CronJob(cfg.Schedule, cfg.WithSeconds), gocron.NewTask(s.tick))
	}()
	if err != nil {
		if shutdownErr := sch.Shutdown(); shutdownErr != nil {
			err = errors.Join(err, fmt.Errorf("shutting down scheduler: %w", shutdownErr))
		}
		return nil, fmt.Errorf("invalid schedule: %w", err)
	}
	s.scheduler = sch
	return s, nil
}

func clone(m map[string]string) map[string]string {
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func (s *schedulerSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true}
}

func (s *schedulerSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil, errors.New("produce already called")
	}
	if buffer < 0 {
		return nil, errors.New("buffer cannot be negative")
	}
	if s.closed {
		return nil, errors.New("source is closed")
	}
	s.started = true
	s.logger = connectors.LoggerFromContext(ctx)
	capacity := buffer
	if capacity == 0 {
		// A one-slot buffer preserves non-blocking startup delivery before the pipeline receives.
		capacity = 1
	}
	s.channel = make(chan *message.RunnerMessage, capacity)
	s.scheduler.Start()
	if s.cfg.RunOnStart {
		go s.tick()
	}
	return s.channel, nil
}

func (s *schedulerSource) tick() {
	defer s.Recover("scheduler tick")
	firedAt := s.clock.Now()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.tickDone()
		return
	}
	limit := 1
	if s.cfg.Overlap == overlapConcurrent {
		limit = s.cfg.MaxConcurrent
	}
	if s.cfg.Overlap == overlapQueue && s.inflight >= 1 {
		s.pending = true
		s.pendingAt = firedAt
		s.mu.Unlock()
		s.tickDone()
		return
	}
	if s.inflight >= limit {
		if s.logger != nil {
			s.logger.Warn("scheduler tick dropped: overlap limit reached")
		}
		s.mu.Unlock()
		s.tickDone()
		return
	}
	s.sequence++
	seq := s.sequence
	s.inflight++
	s.mu.Unlock()
	s.tickClaimed(seq, firedAt)
}

func (s *schedulerSource) tickClaimed(seq uint64, firedAt time.Time) {
	defer s.Recover("scheduler claimed tick")
	s.mu.Lock()
	if s.closed {
		s.inflight--
		s.mu.Unlock()
		s.tickDone()
		return
	}
	var timer clockwork.Timer
	s.timers[seq] = timer
	meta := clone(s.cfg.Metadata)
	meta["scheduler.expression"] = s.cfg.Schedule
	meta["scheduler.scheduledAt"] = firedAt.Format(time.RFC3339Nano)
	meta["scheduler.firedAt"] = firedAt.Format(time.RFC3339Nano)
	meta["scheduler.sequence"] = fmt.Sprint(seq)
	msg := newScheduleMessage(uuid.NewString(), []byte(s.cfg.Payload), meta, func(nak bool) { s.settle(seq, nak) })
	ch := s.channel
	logger := s.logger
	select {
	case ch <- message.NewRunnerMessage(msg):
	default:
		delete(s.timers, seq)
		if timer != nil {
			timer.Stop()
		}
		s.inflight--
		if logger != nil {
			logger.Warn("scheduler tick dropped: output channel is full", "sequence", seq)
		}
	}
	if _, ok := s.timers[seq]; ok {
		// AfterFunc has no waiter goroutine to strand when settlement stops the timer.
		timer = s.clock.AfterFunc(s.cfg.RunTimeout, func() {
			if s.settle(seq, false) && logger != nil {
				logger.Warn("scheduler run timed out", "sequence", seq)
			}
		})
		s.timers[seq] = timer
	}
	s.mu.Unlock()
	s.tickDone()
}

func (s *schedulerSource) tickDone() {
	if s.onTick != nil {
		s.onTick()
	}
}

func (s *schedulerSource) settle(seq uint64, nak bool) bool {
	s.mu.Lock()
	timer, ok := s.timers[seq]
	if !ok {
		s.mu.Unlock()
		return false
	}
	delete(s.timers, seq)
	if timer != nil {
		timer.Stop()
	}
	s.inflight--
	queued := s.pending && !s.closed && s.cfg.Overlap == overlapQueue
	if queued {
		s.pending = false
		s.inflight++
		s.sequence++
		queuedSeq := s.sequence
		queuedAt := s.pendingAt
		go s.tickClaimed(queuedSeq, queuedAt)
	}
	logger := s.logger
	s.mu.Unlock()
	if nak && logger != nil {
		logger.Warn("scheduler run was negatively acknowledged", "sequence", seq)
	}
	return true
}

func (s *schedulerSource) Close() error {
	s.mu.Lock()
	if s.closed {
		done := s.closeDone
		s.mu.Unlock()
		<-done
		return s.closeErr
	}
	s.closed = true
	s.mu.Unlock()
	err := s.scheduler.Shutdown()
	s.mu.Lock()
	for _, t := range s.timers {
		if t != nil {
			t.Stop()
		}
	}
	s.timers = make(map[uint64]clockwork.Timer)
	s.inflight = 0
	s.pending = false
	if s.channel != nil {
		close(s.channel)
	}
	s.closeErr = err
	close(s.closeDone)
	s.mu.Unlock()
	return err
}

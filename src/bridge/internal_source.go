package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/broker"
	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	internalReceiveRetryDelay = 100 * time.Millisecond
	internalSettleAttempts    = 3
	// internalStopTimeout bounds the wait for the producer on close. It can be blocked in
	// a log write, which cancellation does not interrupt.
	internalStopTimeout = 5 * time.Second
)

type internalSource struct {
	logLevel    slog.Level
	consumer    *broker.Consumer
	stopTimeout time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	closed bool
}

var (
	_ connectors.Source                         = (*internalSource)(nil)
	_ connectors.StableEventIDSource            = (*internalSource)(nil)
	_ connectors.SettlementCapabilitiesProvider = (*internalSource)(nil)
	_ message.SourceMessage                     = (*internalMessage)(nil)
	_ message.TraceContextProvider              = (*internalMessage)(nil)
)

func (b *EventsBridge) newInternalSource() (*internalSource, error) {
	if b.broker == nil {
		return nil, errors.New("internal source requires a broker")
	}
	options, err := config.ParseInternalOptions(b.cfg.Source.Options)
	if err != nil {
		return nil, err
	}
	consumer, err := b.broker.Consumer(b.pipelineName(), options.Topic)
	if err != nil {
		return nil, fmt.Errorf("open internal subscription %s/%s: %w", b.pipelineName(), options.Topic, err)
	}
	source := &internalSource{consumer: consumer, logLevel: slog.LevelDebug, stopTimeout: internalStopTimeout}
	if b.cfg.Source.CaptureLogs {
		source.logLevel = slog.LevelInfo
	}
	return source, nil
}

func (*internalSource) StableEventID() {}

func (*internalSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true}
}

func (s *internalSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, broker.ErrClosed
	}
	if s.done != nil {
		select {
		case <-s.done:
		default:
			return nil, errors.New("internal source is already producing")
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	out := make(chan *message.RunnerMessage, buffer)
	done := make(chan struct{})
	s.cancel, s.done = cancel, done
	go func() {
		defer close(done)
		defer close(out)
		defer cancel()
		s.produce(ctx, out)
	}()
	return out, nil
}

func (s *internalSource) produce(ctx context.Context, out chan<- *message.RunnerMessage) {
	logger := connectors.LoggerFromContext(ctx)
	for ctx.Err() == nil {
		delivery, err := s.consumer.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, broker.ErrClosed) {
				return
			}
			logger.Error("failed to receive internal event", "error", err)
			timer := time.NewTimer(internalReceiveRetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}

		envelope, err := decodeEventEnvelope(delivery.Body)
		if err == nil && envelope.Metadata[eventMetadataPrefix+"id"] == "" {
			err = errors.New("event has no ID")
		}
		msg := &internalMessage{eventEnvelope: envelope, delivery: delivery, logger: logger, stopping: ctx.Done()}
		if err != nil {
			logger.Error("failed to decode internal event", "deliveryId", string(delivery.ID), "error", err)
			if err := msg.nak(ctx); err != nil && ctx.Err() == nil {
				logger.Error("failed to reject malformed internal event", "deliveryId", string(delivery.ID), "error", err)
			}
			continue
		}
		connectors.LoggerFromContext(ctx).Log(ctx, s.logLevel, "event received",
			append(eventLogFields(envelope.Metadata), "attempt", delivery.Attempt)...)
		select {
		case out <- message.NewRunnerMessage(msg):
		case <-ctx.Done():
			return
		}
	}
}

// Close stops the producer and releases its claims. A producer that does not stop in time
// is left behind: its consumer is closed, so it cannot claim or settle further events.
func (s *internalSource) Close() error {
	s.mu.Lock()
	s.closed = true
	cancel, done := s.cancel, s.done
	s.mu.Unlock()
	if cancel != nil {
		cancel()
		timer := time.NewTimer(s.stopTimeout)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
		}
	}
	return s.consumer.Close()
}

type internalMessage struct {
	eventEnvelope
	delivery *broker.Delivery
	logger   *slog.Logger
	// stopping is closed when the source stops producing.
	stopping <-chan struct{}
}

func (m *internalMessage) GetID() []byte {
	return []byte(m.Metadata[eventMetadataPrefix+"id"])
}

// GetMetadata returns a copy, so that a runner cannot alter the lineage of the event.
func (m *internalMessage) GetMetadata() (map[string]string, error) {
	return common.CopyMap(m.Metadata, nil), nil
}

func (m *internalMessage) GetData() ([]byte, error) { return m.Data, nil }

// expiry returns when the event stops being useful. An absent or invalid value means never.
func (m *internalMessage) expiry() (time.Time, bool) {
	expires, err := time.Parse(time.RFC3339Nano, m.Metadata[eventExpiresKey])
	return expires, err == nil
}

// messageExpiry reads the expiry from the stored event, so that only emit can set it.
func messageExpiry(msg *message.RunnerMessage) (time.Time, bool) {
	if msg == nil {
		return time.Time{}, false
	}
	internal, ok := msg.GetOriginal().(*internalMessage)
	if !ok {
		return time.Time{}, false
	}
	return internal.expiry()
}

func (m *internalMessage) W3CTraceContext() map[string]string {
	return message.TraceContextFrom(func(key string) (string, bool) {
		value, ok := m.Trace[key]
		return value, ok
	})
}

func (m *internalMessage) Ack(*message.Reply) error {
	return retrySettle(m.stopping, func() error {
		return m.delivery.Ack(context.Background())
	})
}

// retrySettle repeats a failed ACK or NAK a few times, because the claim stays held until
// one of them is committed. A repeated settlement of a settled delivery is not an error.
func retrySettle(stopping <-chan struct{}, settle func() error) error {
	for attempt := 1; ; attempt++ {
		err := settle()
		if err == nil || errors.Is(err, broker.ErrDeliverySettled) {
			return nil
		}
		if attempt == internalSettleAttempts || errors.Is(err, broker.ErrClosed) {
			return err
		}
		select {
		case <-stopping:
			return err
		case <-time.After(internalReceiveRetryDelay):
		}
	}
}

// Nak schedules another delivery. While the source is stopping the claim is kept instead,
// so that Close releases it without counting an attempt against the event.
func (m *internalMessage) Nak() error {
	select {
	case <-m.stopping:
		return nil
	default:
	}
	return m.nak(context.Background())
}

func (m *internalMessage) nak(ctx context.Context) error {
	return retrySettle(m.stopping, func() error {
		dead, err := m.delivery.Nak(ctx)
		if dead && err == nil {
			m.logger.Error("internal event moved to dead queue", eventLogFields(m.Metadata)...)
		}
		return err
	})
}

package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"maragu.dev/goqite"
)

const (
	queueTimestamp = "2006-01-02T15:04:05.000Z07:00"
	// A fixed timestamp distinguishes claims from scheduled rows on recovery.
	claimTimestamp = "9999-12-31T23:59:59.999Z"
	claimTimeout   = 100 * 365 * 24 * time.Hour
)

var (
	ErrQueueFull           = errors.New("broker queue is full")
	ErrUnknownSubscription = errors.New("broker subscription does not exist")
	ErrConsumerActive      = errors.New("broker subscription already has an active consumer")
	ErrDeliverySettled     = errors.New("broker delivery is already settled")
)

// Subscription configures one pipeline's queue for a topic.
type Subscription struct {
	Pipeline      string
	Topic         string
	MaxDeliveries int
	RetryDelay    time.Duration
	MaxRetryDelay time.Duration
}

// QueueStats describes one subscription. Pending includes claimed events.
type QueueStats struct {
	Pending int
	Delayed int
	Dead    int
}

type subscriptionQueue struct {
	Subscription
	name      string
	main      *goqite.Queue
	stats     QueueStats
	reserved  int
	nextRetry string
	consumer  *Consumer
}

func (q *subscriptionQueue) retryName() string { return q.name + "/retry" }
func (q *subscriptionQueue) deadName() string  { return q.name + "/dead" }

type queueState struct {
	// mu protects committed queue state and publish reservations.
	mu      sync.Mutex
	byName  map[string]*subscriptionQueue
	byTopic map[string][]*subscriptionQueue
	changed chan struct{}
	stop    chan struct{}
	done    chan struct{}
}

func normalizeSubscriptions(input []Subscription) ([]Subscription, error) {
	out := make([]Subscription, 0, len(input))
	seen := make(map[string]bool)
	for _, sub := range input {
		if !validQueueComponent(sub.Pipeline) || !validQueueComponent(sub.Topic) {
			return nil, fmt.Errorf("invalid broker subscription %q/%q", sub.Pipeline, sub.Topic)
		}
		name := sub.Pipeline + "/" + sub.Topic
		for _, queue := range []string{name, name + "/retry", name + "/dead"} {
			if seen[queue] {
				return nil, fmt.Errorf("duplicate broker queue name %q", queue)
			}
			seen[queue] = true
		}
		if sub.MaxDeliveries < 0 || sub.RetryDelay < 0 || sub.MaxRetryDelay < 0 {
			return nil, fmt.Errorf("negative delivery limit or retry delay for %q", name)
		}
		if sub.MaxDeliveries == 0 {
			sub.MaxDeliveries = 5
		}
		if sub.RetryDelay == 0 {
			sub.RetryDelay = time.Second
		}
		if sub.MaxRetryDelay == 0 {
			sub.MaxRetryDelay = time.Minute
		}
		out = append(out, sub)
	}
	return out, nil
}

func validQueueComponent(name string) bool {
	return name != "" && !strings.Contains(name, "/")
}

func timestamp(t time.Time) string { return t.UTC().Format(queueTimestamp) }

func (b *Broker) openQueues(ctx context.Context) error {
	b.queues.byName = make(map[string]*subscriptionQueue)
	b.queues.byTopic = make(map[string][]*subscriptionQueue)
	b.queues.changed = make(chan struct{})
	b.queues.stop = make(chan struct{})
	b.queues.done = make(chan struct{})
	for _, sub := range b.options.Subscriptions {
		name := sub.Pipeline + "/" + sub.Topic
		q := &subscriptionQueue{Subscription: sub, name: name,
			main: goqite.New(goqite.NewOpts{DB: b.db, Name: name, Timeout: claimTimeout, MaxReceive: math.MaxInt}),
		}
		b.queues.byName[name] = q
		b.queues.byTopic[sub.Topic] = append(b.queues.byTopic[sub.Topic], q)
	}
	if len(b.queues.byName) == 0 {
		return nil
	}
	tx, err := b.conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin broker queue recovery: %w", err)
	}
	for _, q := range b.queues.byName {
		if err := q.recover(ctx, tx); err != nil {
			return errors.Join(fmt.Errorf("recover queue %q: %w", q.name, err), tx.Rollback())
		}
	}
	b.committing.Store(true)
	err = tx.Commit()
	b.committing.Store(false)
	if err != nil {
		return fmt.Errorf("commit broker queue recovery: %w", err)
	}
	return nil
}

func (q *subscriptionQueue) recover(ctx context.Context, tx *sql.Tx) error {
	now := timestamp(time.Now())
	if _, err := tx.ExecContext(ctx, `UPDATE goqite SET timeout = ? WHERE queue = ? AND timeout = ?`, now, q.name, claimTimestamp); err != nil {
		return err
	}
	if _, err := q.promote(ctx, tx, now); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM goqite WHERE queue = ?),
		(SELECT count(*) FROM goqite WHERE queue = ?),
		(SELECT count(*) FROM goqite WHERE queue = ?)`, q.name, q.retryName(), q.deadName()).
		Scan(&q.stats.Pending, &q.stats.Delayed, &q.stats.Dead); err != nil {
		return err
	}
	next, err := q.retryDeadline(ctx, tx)
	q.nextRetry = next
	return err
}

func (b *Broker) notifyQueues() {
	close(b.queues.changed)
	b.queues.changed = make(chan struct{})
}

func (b *Broker) queuesClosed() bool {
	select {
	case <-b.queues.stop:
		return true
	default:
		return false
	}
}

// Publish atomically enqueues a copy for every subscription to topic.
func (b *Broker) Publish(ctx context.Context, topic string, body []byte, wait time.Duration) error {
	return b.PublishAt(ctx, topic, body, wait, time.Time{})
}

// PublishAt is Publish for an event that is not delivered before due. A zero or past due delivers it
// at once.
func (b *Broker) PublishAt(ctx context.Context, topic string, body []byte, wait time.Duration, due time.Time) error {
	deadline := time.Now().Add(wait)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if timer != nil && !time.Now().Before(deadline) {
			return ErrQueueFull
		}
		queues := b.queues.byTopic[topic]
		changed, err := b.reserve(queues)
		if err == nil {
			return b.publish(ctx, queues, body, due)
		}
		if !errors.Is(err, ErrQueueFull) || wait <= 0 {
			return err
		}
		if timer == nil {
			timer = time.NewTimer(time.Until(deadline))
		}
		select {
		case <-timer.C:
			return ErrQueueFull
		case <-ctx.Done():
			return ctx.Err()
		case <-b.queues.stop:
			return ErrClosed
		case <-changed:
		}
	}
}

func (b *Broker) reserve(queues []*subscriptionQueue) (<-chan struct{}, error) {
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	if b.queuesClosed() {
		return nil, ErrClosed
	}
	if len(queues) == 0 {
		return nil, ErrUnknownSubscription
	}
	for _, q := range queues {
		if q.stats.Pending+q.stats.Delayed+q.reserved >= b.options.MaxPending {
			return b.queues.changed, ErrQueueFull
		}
	}
	for _, q := range queues {
		q.reserved++
	}
	return nil, nil
}

func (b *Broker) publish(ctx context.Context, queues []*subscriptionQueue, body []byte, due time.Time) error {
	if body == nil {
		body = []byte{}
	}
	var delayed bool
	var dueTimestamp string
	err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		delayed = !due.IsZero() && due.After(time.Now())
		if delayed {
			dueTimestamp = timestamp(due)
		}
		for _, q := range queues {
			var err error
			if delayed {
				// The retry queue holds every event that is not due yet, also across restarts.
				_, err = tx.ExecContext(ctx, `INSERT INTO goqite (queue, body, timeout) VALUES (?, ?, ?)`, q.retryName(), body, dueTimestamp)
			} else {
				err = q.main.SendTx(ctx, tx, goqite.Message{Body: body})
			}
			if err != nil {
				return fmt.Errorf("publish to %q: %w", q.name, err)
			}
		}
		return nil
	}, func() {
		for _, q := range queues {
			q.reserved--
			if delayed {
				q.stats.Delayed++
				if q.nextRetry == "" || dueTimestamp < q.nextRetry {
					q.nextRetry = dueTimestamp
				}
			} else {
				q.stats.Pending++
			}
		}
		b.notifyQueues()
	})
	if err != nil {
		b.queues.mu.Lock()
		for _, q := range queues {
			q.reserved--
		}
		b.notifyQueues()
		b.queues.mu.Unlock()
	}
	return err
}

// UnsubscribedQueues lists nonempty queues outside the configured subscriptions.
func (b *Broker) UnsubscribedQueues(ctx context.Context) ([]string, error) {
	names := []string{}
	err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) (err error) {
		rows, err := tx.QueryContext(ctx, "SELECT DISTINCT queue FROM goqite ORDER BY queue")
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, rows.Close()) }()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			if !b.ownsQueue(name) {
				names = append(names, name)
			}
		}
		return rows.Err()
	}, nil)
	if err != nil {
		return nil, err
	}
	return names, nil
}

func (b *Broker) ownsQueue(name string) bool {
	if b.queues.byName[name] != nil {
		return true
	}
	separator := strings.LastIndexByte(name, '/')
	if separator < 0 {
		return false
	}
	suffix := name[separator+1:]
	return (suffix == "retry" || suffix == "dead") && b.queues.byName[name[:separator]] != nil
}

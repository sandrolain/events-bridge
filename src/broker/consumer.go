package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"maragu.dev/goqite"
)

// Consumer owns the outstanding claims for one subscription.
type Consumer struct {
	broker  *Broker
	queue   *subscriptionQueue
	claims  map[*Delivery]claim
	closed  bool
	closeMu sync.Mutex
}

type claim struct {
	id      goqite.ID
	attempt int
}

// Delivery is a claimed event. Its first attempt is numbered one.
type Delivery struct {
	ID      goqite.ID
	Body    []byte
	Attempt int

	consumer *Consumer
}

// Consumer opens the exclusive consumer for a configured subscription.
func (b *Broker) Consumer(pipeline, topic string) (*Consumer, error) {
	for {
		b.queues.mu.Lock()
		if b.queuesClosed() {
			b.queues.mu.Unlock()
			return nil, ErrClosed
		}
		q := b.queues.byName[pipeline+"/"+topic]
		if q == nil || q.Pipeline != pipeline || q.Topic != topic {
			b.queues.mu.Unlock()
			return nil, ErrUnknownSubscription
		}
		if q.consumer == nil {
			c := &Consumer{broker: b, queue: q, claims: make(map[*Delivery]claim)}
			q.consumer = c
			b.queues.mu.Unlock()
			return c, nil
		}
		previous := q.consumer
		if !previous.closed {
			b.queues.mu.Unlock()
			return nil, ErrConsumerActive
		}
		b.queues.mu.Unlock()
		if err := previous.Close(); err != nil {
			return nil, err
		}
	}
}

// Receive waits for an event or for the context or consumer to close.
func (c *Consumer) Receive(ctx context.Context) (*Delivery, error) {
	b := c.broker
	for {
		ready, closed, changed := c.receiveState()
		if closed {
			return nil, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if ready {
			delivery, err := c.receive(ctx)
			if err != nil || delivery != nil {
				return delivery, err
			}
		}
		if err := b.waitForDelivery(ctx, changed, ready); err != nil {
			return nil, err
		}
	}
}

func (c *Consumer) receiveState() (ready, closed bool, changed <-chan struct{}) {
	b := c.broker
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	return c.queue.stats.Pending > len(c.claims), c.closed || b.queuesClosed(), b.queues.changed
}

func (b *Broker) waitForDelivery(ctx context.Context, changed <-chan struct{}, poll bool) error {
	var wake <-chan time.Time
	if poll {
		// SQLite can report no available row after the wall clock moves backwards.
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		wake = timer.C
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.queues.stop:
		return ErrClosed
	case <-changed:
	case <-wake:
	}
	return nil
}

func (c *Consumer) isClosed() bool {
	b := c.broker
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	return c.closed || b.queuesClosed()
}

func (c *Consumer) receive(ctx context.Context) (*Delivery, error) {
	b, q := c.broker, c.queue
	var delivery *Delivery
	var dead int
	err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if c.isClosed() {
			return ErrClosed
		}
		for {
			message, err := q.main.ReceiveTx(ctx, tx)
			if err != nil || message == nil {
				return err
			}
			var attempt int
			if err := tx.QueryRowContext(ctx, `UPDATE goqite SET timeout = ? WHERE id = ? RETURNING received`,
				claimTimestamp, message.ID).Scan(&attempt); err != nil {
				return err
			}
			if attempt > q.MaxDeliveries {
				if _, err := tx.ExecContext(ctx, `UPDATE goqite SET queue = ?, timeout = ?
					WHERE id = ? AND queue = ? AND timeout = ? AND received = ?`,
					q.deadName(), timestamp(time.Now()), message.ID, q.name, claimTimestamp, attempt); err != nil {
					return err
				}
				dead++
				continue
			}
			delivery = &Delivery{ID: message.ID, Body: message.Body, Attempt: attempt, consumer: c}
			return nil
		}
	}, func() {
		q.stats.Pending -= dead
		q.stats.Dead += dead
		if delivery != nil {
			c.claims[delivery] = claim{id: delivery.ID, attempt: delivery.Attempt}
		}
		if dead > 0 {
			b.notifyQueues()
		}
	})
	if err != nil {
		return nil, fmt.Errorf("receive from %q: %w", q.name, err)
	}
	return delivery, nil
}

// Ack deletes the claimed event.
func (d *Delivery) Ack(ctx context.Context) error {
	_, err := d.settle(ctx, false)
	return err
}

// Nak schedules another attempt or returns true if the event moved to the dead queue.
func (d *Delivery) Nak(ctx context.Context) (dead bool, err error) {
	return d.settle(ctx, true)
}

func (d *Delivery) settle(ctx context.Context, retry bool) (bool, error) {
	c := d.consumer
	if c == nil {
		return false, ErrDeliverySettled
	}
	b, q := c.broker, c.queue
	var claimed claim
	var dead bool
	var due string
	err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var err error
		claimed, err = c.lookupClaim(d)
		if err != nil {
			return err
		}
		dead = retry && claimed.attempt >= q.MaxDeliveries
		if retry {
			now := time.Now()
			if !dead {
				now = now.Add(q.retryDelay(claimed.attempt))
			}
			due = timestamp(now)
		}
		return q.settleClaim(ctx, tx, claimed, retry, dead, due)
	}, func() {
		delete(c.claims, d)
		q.stats.Pending--
		switch {
		case dead:
			q.stats.Dead++
		case retry:
			q.stats.Delayed++
			if q.nextRetry == "" || due < q.nextRetry {
				q.nextRetry = due
			}
		}
		b.notifyQueues()
	})
	if err != nil {
		return false, fmt.Errorf("settle delivery from %q: %w", q.name, err)
	}
	return dead, nil
}

func (c *Consumer) lookupClaim(d *Delivery) (claim, error) {
	b := c.broker
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	if c.closed || b.queuesClosed() {
		return claim{}, ErrClosed
	}
	claimed, ok := c.claims[d]
	if !ok {
		return claim{}, ErrDeliverySettled
	}
	return claimed, nil
}

func (q *subscriptionQueue) settleClaim(ctx context.Context, tx *sql.Tx, claimed claim, retry, dead bool, due string) error {
	// Earlier operations in this batch may have settled the same delivery.
	const predicate = " WHERE id = ? AND queue = ? AND timeout = ? AND received = ?"
	var result sql.Result
	var err error
	if retry {
		destination := q.retryName()
		if dead {
			destination = q.deadName()
		}
		result, err = tx.ExecContext(ctx, "UPDATE goqite SET queue = ?, timeout = ?"+predicate,
			destination, due, claimed.id, q.name, claimTimestamp, claimed.attempt)
	} else {
		result, err = tx.ExecContext(ctx, "DELETE FROM goqite"+predicate, claimed.id, q.name, claimTimestamp, claimed.attempt)
	}
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count == 0 {
		return ErrDeliverySettled
	}
	return err
}

// Close releases outstanding claims and makes the subscription available again.
func (c *Consumer) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	b, q := c.broker, c.queue
	b.queues.mu.Lock()
	if q.consumer != c {
		b.queues.mu.Unlock()
		return nil
	}
	c.closed = true
	b.notifyQueues()
	b.queues.mu.Unlock()

	err := b.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE goqite SET timeout = ?, received = received - 1
			WHERE queue = ? AND timeout = ?`, timestamp(time.Now()), q.name, claimTimestamp)
		return err
	}, func() {
		clear(c.claims)
		q.consumer = nil
		b.notifyQueues()
	})
	if err != nil {
		return fmt.Errorf("release claims for %q: %w", q.name, err)
	}
	return nil
}

func (b *Broker) closeQueues() error {
	b.queues.mu.Lock()
	close(b.queues.stop)
	var consumers []*Consumer
	for _, q := range b.queues.byName {
		if q.consumer != nil {
			consumers = append(consumers, q.consumer)
		}
	}
	b.queues.mu.Unlock()
	<-b.queues.done

	var err error
	for _, c := range consumers {
		err = errors.Join(err, c.Close())
	}
	return err
}

package broker

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

func (q *subscriptionQueue) retryDelay(attempt int) time.Duration {
	delay := min(q.RetryDelay, q.MaxRetryDelay)
	for range attempt - 1 {
		if delay > q.MaxRetryDelay/2 {
			return q.MaxRetryDelay
		}
		delay *= 2
	}
	return delay
}

func (q *subscriptionQueue) retryDeadline(ctx context.Context, tx *sql.Tx) (string, error) {
	var next string
	err := tx.QueryRowContext(ctx, `SELECT coalesce(min(timeout), '') FROM goqite WHERE queue = ?`,
		q.retryName()).Scan(&next)
	return next, err
}

func (q *subscriptionQueue) promote(ctx context.Context, tx *sql.Tx, now string) (int64, error) {
	result, err := tx.ExecContext(ctx, `UPDATE goqite SET queue = ?, timeout = ?
		WHERE queue = ? AND timeout <= ?`, q.name, now, q.retryName(), now)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (b *Broker) runRetries() {
	defer close(b.queues.done)
	for !b.queuesClosed() {
		next, changed, err := b.advanceRetries()
		if err != nil {
			b.options.Logger.Error("broker retry promotion failed", "error", err)
			next = time.Now().Add(time.Second)
			// A failing transaction gets a bounded retry delay.
			changed = nil
		}
		var timer *time.Timer
		var wake <-chan time.Time
		if !next.IsZero() {
			timer = time.NewTimer(time.Until(next))
			wake = timer.C
		}
		select {
		case <-b.queues.stop:
		case <-changed:
		case <-wake:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (b *Broker) advanceRetries() (time.Time, <-chan struct{}, error) {
	q, next, changed := b.nextRetry()
	if q == nil {
		return time.Time{}, changed, nil
	}
	deadline, err := time.Parse(queueTimestamp, next)
	if err != nil || time.Now().Before(deadline) {
		return deadline, changed, err
	}
	if err := b.promoteRetries(q, timestamp(time.Now())); err != nil {
		return time.Time{}, nil, fmt.Errorf("promote retries for %q: %w", q.name, err)
	}
	return time.Now(), changed, nil
}

func (b *Broker) nextRetry() (*subscriptionQueue, string, <-chan struct{}) {
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	var queue *subscriptionQueue
	var next string
	for _, q := range b.queues.byName {
		if q.nextRetry != "" && (next == "" || q.nextRetry < next) {
			queue, next = q, q.nextRetry
		}
	}
	return queue, next, b.queues.changed
}

func (b *Broker) promoteRetries(q *subscriptionQueue, now string) error {
	var moved int64
	var next string
	return b.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		var err error
		moved, err = q.promote(ctx, tx, now)
		if err != nil {
			return err
		}
		next, err = q.retryDeadline(ctx, tx)
		return err
	}, func() {
		q.nextRetry = next
		q.stats.Delayed -= int(moved)
		q.stats.Pending += int(moved)
		if moved > 0 {
			b.notifyQueues()
		}
	})
}

package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ErrDeadEventNotFound indicates that an event is not in the requested dead queue.
var ErrDeadEventNotFound = errors.New("broker dead event does not exist")

// DeadEvent is an event currently held in a subscription's dead queue.
type DeadEvent struct {
	ID       string
	Pipeline string
	Topic    string
	Attempts int
	Created  time.Time
	Body     []byte
}

// DeadEvents returns a page of dead events ordered by creation time and ID.
func (b *Broker) DeadEvents(ctx context.Context, pipeline, topic string, limit, offset int) ([]DeadEvent, error) {
	if limit < 1 || limit > 500 {
		return nil, errors.New("dead event limit must be between 1 and 500")
	}
	if offset < 0 {
		return nil, errors.New("dead event offset must be nonnegative")
	}
	q, err := b.deadQueue(pipeline, topic)
	if err != nil {
		return nil, err
	}
	items := make([]DeadEvent, 0, limit)
	err = b.do(ctx, func(ctx context.Context, tx *sql.Tx) (err error) {
		rows, err := tx.QueryContext(ctx, `SELECT id, received, created, body FROM goqite
			WHERE queue = ? ORDER BY created, id LIMIT ? OFFSET ?`, q.deadName(), limit, offset)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, rows.Close()) }()
		for rows.Next() {
			var event DeadEvent
			var created string
			if err := rows.Scan(&event.ID, &event.Attempts, &created, &event.Body); err != nil {
				return err
			}
			event.Pipeline, event.Topic = pipeline, topic
			event.Created, err = time.Parse(queueTimestamp, created)
			if err != nil {
				return err
			}
			items = append(items, event)
		}
		return rows.Err()
	}, nil)
	if err != nil {
		return nil, err
	}
	return items, nil
}

// RequeueDead moves a dead event back to its subscription's live queue. If rewrite is not nil, it
// returns the body to store.
func (b *Broker) RequeueDead(ctx context.Context, pipeline, topic, id string, rewrite func([]byte) []byte) error {
	q, err := b.deadQueue(pipeline, topic)
	if err != nil {
		return err
	}
	b.queues.mu.Lock()
	if b.queuesClosed() {
		b.queues.mu.Unlock()
		return ErrClosed
	}
	if q.stats.Pending+q.stats.Delayed+q.reserved >= b.options.MaxPending {
		b.queues.mu.Unlock()
		return ErrQueueFull
	}
	q.reserved++
	b.queues.mu.Unlock()

	err = b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var body []byte
		err := tx.QueryRowContext(ctx, `SELECT body FROM goqite WHERE id = ? AND queue = ?`, id, q.deadName()).Scan(&body)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrDeadEventNotFound
		}
		if err != nil {
			return err
		}
		if rewrite != nil {
			body = rewrite(body)
		}
		result, err := tx.ExecContext(ctx, `UPDATE goqite SET queue = ?, timeout = ?, received = 0, body = ?
			WHERE id = ? AND queue = ?`, q.name, timestamp(time.Now()), body, id, q.deadName())
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count == 0 {
			return ErrDeadEventNotFound
		}
		return nil
	}, func() {
		q.reserved--
		q.stats.Dead--
		q.stats.Pending++
		b.notifyQueues()
	})
	if err != nil {
		b.queues.mu.Lock()
		q.reserved--
		b.queues.mu.Unlock()
		if errors.Is(err, ErrDeadEventNotFound) {
			return ErrDeadEventNotFound
		}
		return fmt.Errorf("requeue dead event %q: %w", id, err)
	}
	return nil
}

// DeleteDead permanently removes an event from its subscription's dead queue.
func (b *Broker) DeleteDead(ctx context.Context, pipeline, topic, id string) error {
	q, err := b.deadQueue(pipeline, topic)
	if err != nil {
		return err
	}
	return b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, "DELETE FROM goqite WHERE id = ? AND queue = ?", id, q.deadName())
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count == 0 {
			return ErrDeadEventNotFound
		}
		return nil
	}, func() {
		q.stats.Dead--
		b.notifyQueues()
	})
}

func (b *Broker) deadQueue(pipeline, topic string) (*subscriptionQueue, error) {
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	if b.queuesClosed() {
		return nil, ErrClosed
	}
	q := b.queues.byName[pipeline+"/"+topic]
	if q == nil || q.Pipeline != pipeline || q.Topic != topic {
		return nil, ErrUnknownSubscription
	}
	return q, nil
}

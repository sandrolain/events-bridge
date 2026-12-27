package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

const writerBatchSize = 256

const (
	operationPending uint32 = iota
	operationStarted
	operationCanceled
)

type operation struct {
	ctx      context.Context
	run      func(context.Context, *sql.Tx) error
	onCommit func()
	result   chan error
	state    atomic.Uint32
}

// do waits for the committed result. Cancellation can withdraw queued work.
// run leaves transaction control to the writer. onCommit runs under queues.mu.
func (b *Broker) do(ctx context.Context, run func(context.Context, *sql.Tx) error, onCommit func()) error {
	op := &operation{ctx: ctx, run: run, onCommit: onCommit, result: make(chan error, 1)}
	b.admission.RLock()
	select {
	case <-b.closing:
		b.admission.RUnlock()
		return ErrClosed
	default:
	}
	select {
	case b.pending <- op:
		b.admission.RUnlock()
	case <-b.closing:
		b.admission.RUnlock()
		return ErrClosed
	case <-ctx.Done():
		b.admission.RUnlock()
		return ctx.Err()
	}

	select {
	case err := <-op.result:
		return err
	case <-ctx.Done():
		if op.state.CompareAndSwap(operationPending, operationCanceled) {
			return ctx.Err()
		}
		return <-op.result
	}
}

func (b *Broker) write() {
	defer close(b.done)
	var ticks <-chan time.Time
	if b.options.SyncInterval > 0 {
		ticker := time.NewTicker(b.options.SyncInterval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	batch := make([]*operation, 0, writerBatchSize)
	for {
		select {
		case <-ticks:
			if err := b.checkpoint(); err != nil {
				b.options.Logger.Warn("broker WAL checkpoint failed", "error", err)
			}
		case op, ok := <-b.pending:
			if !ok {
				return
			}
			batch = append(batch, op)
		drain:
			for len(batch) < cap(batch) {
				select {
				case op, ok := <-b.pending:
					if !ok {
						break drain
					}
					batch = append(batch, op)
				default:
					break drain
				}
			}
			b.writeBatch(batch)
			clear(batch)
			batch = batch[:0]
		}
	}
}

func (b *Broker) writeBatch(batch []*operation) {
	results, batchErr := b.transact(batch)
	if batchErr == nil {
		b.queues.mu.Lock()
		for i, op := range batch {
			if results[i] == nil && op.onCommit != nil {
				op.onCommit()
			}
		}
		b.commits.Add(1)
		b.queues.mu.Unlock()
	}
	for i, op := range batch {
		if batchErr != nil {
			op.result <- batchErr
		} else {
			op.result <- results[i]
		}
	}
}

func (b *Broker) transact(batch []*operation) ([]error, error) {
	ctx := context.Background()
	tx, err := b.conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin broker batch: %w", err)
	}

	results := make([]error, len(batch))
	for i, op := range batch {
		if !op.state.CompareAndSwap(operationPending, operationStarted) {
			results[i] = op.ctx.Err()
			continue
		}
		if err := op.ctx.Err(); err != nil {
			results[i] = err
			continue
		}
		results[i], err = runOperation(context.WithoutCancel(op.ctx), tx, op.run)
		if err != nil {
			return nil, errors.Join(err, tx.Rollback())
		}
	}
	b.committing.Store(true)
	err = tx.Commit()
	b.committing.Store(false)
	if err != nil {
		b.commitErrors.Add(1)
		return nil, fmt.Errorf("commit broker batch: %w", err)
	}
	return results, nil
}

func runOperation(ctx context.Context, tx *sql.Tx, run func(context.Context, *sql.Tx) error) (operationErr, batchErr error) {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT broker_operation"); err != nil {
		return nil, fmt.Errorf("create broker savepoint: %w", err)
	}
	operationErr = invoke(ctx, tx, run)
	if operationErr != nil {
		if _, err := tx.ExecContext(ctx, "ROLLBACK TO broker_operation"); err != nil {
			return nil, fmt.Errorf("rollback broker savepoint: %w", errors.Join(operationErr, err))
		}
	}
	if _, err := tx.ExecContext(ctx, "RELEASE broker_operation"); err != nil {
		return nil, fmt.Errorf("release broker savepoint: %w", err)
	}
	return operationErr, nil
}

func invoke(ctx context.Context, tx *sql.Tx, run func(context.Context, *sql.Tx) error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("broker operation panicked: %v", value)
		}
	}()
	return run(ctx, tx)
}

func (b *Broker) checkpoint() error {
	var busy, frames, checkpointed int
	err := b.conn.QueryRowContext(context.Background(), "PRAGMA wal_checkpoint(FULL)").Scan(&busy, &frames, &checkpointed)
	if err == nil && busy != 0 {
		err = errors.New("broker WAL checkpoint is busy")
	}
	if err != nil {
		b.checkpointFailures.Add(1)
		return fmt.Errorf("checkpoint broker WAL: %w", err)
	}
	return nil
}

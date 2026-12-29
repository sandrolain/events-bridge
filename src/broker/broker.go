package broker

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

//go:embed schema.sql
var schema string

// ErrClosed indicates that the broker has stopped accepting operations.
var ErrClosed = errors.New("broker is closed")

// Options configures the SQLite writer.
type Options struct {
	Path string
	// SyncInterval controls WAL checkpoints. Zero uses synchronous FULL.
	SyncInterval time.Duration
	// MaxPending bounds live events per subscription. Zero uses 10000.
	MaxPending    int
	Subscriptions []Subscription
	Logger        *slog.Logger
}

// Stats reports committed queue counts and writer transaction totals.
type Stats struct {
	Queues map[string]QueueStats
	// Commits counts successful writer batch commits.
	Commits            uint64
	CommitErrors       uint64
	CheckpointFailures uint64
}

// Broker owns the persistent connection and serializes write transactions.
type Broker struct {
	options Options
	db      *sql.DB
	conn    *sql.Conn
	pending chan *operation
	closing chan struct{}
	done    chan struct{}

	admission sync.RWMutex
	closeOnce sync.Once
	closeErr  error

	committing atomic.Bool

	checkpointFailures atomic.Uint64
	commits            atomic.Uint64
	commitErrors       atomic.Uint64
	queues             queueState
}

// Open initializes the database and starts the writer.
func Open(ctx context.Context, options Options) (*Broker, error) {
	if options.Path == "" {
		return nil, errors.New("broker database path is required")
	}
	if options.SyncInterval < 0 || options.MaxPending < 0 {
		return nil, errors.New("broker sync interval and max pending must be nonnegative")
	}
	if options.MaxPending == 0 {
		options.MaxPending = 10000
	}
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	subscriptions, err := normalizeSubscriptions(options.Subscriptions)
	if err != nil {
		return nil, err
	}
	options.Subscriptions = subscriptions
	path, err := filepath.Abs(options.Path)
	if err != nil {
		return nil, fmt.Errorf("resolve broker database path: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkWALFormat(ctx, path); err != nil {
		return nil, databaseError(path, err)
	}
	// #nosec G304 -- this is the explicitly configured local database path.
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err == nil {
		if err := file.Close(); err != nil {
			return nil, fmt.Errorf("close broker database file: %w", err)
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("create broker database file: %w", err)
	}

	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "_txlock=immediate&mode=rw"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("open broker database: %w", err)
	}
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("connect to broker database: %w", err), db.Close())
	}
	if err := initialize(ctx, conn, options.SyncInterval); err != nil {
		return nil, errors.Join(databaseError(path, err), conn.Close(), db.Close())
	}

	b := &Broker{
		options: options,
		db:      db,
		conn:    conn,
		pending: make(chan *operation, writerBatchSize),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
	}
	// SQLite can roll back a transaction automatically (for example on
	// SQLITE_FULL), while database/sql still considers its Tx active.
	// Reject any implicit commit before the writer detects that failure.
	if err := conn.Raw(func(driverConn any) error {
		hooker, ok := driverConn.(interface{ RegisterCommitHook(sqlite.CommitHookFn) })
		if !ok {
			return errors.New("broker SQLite connection does not support commit hooks")
		}
		hooker.RegisterCommitHook(func() int32 {
			if b.committing.Load() {
				return 0
			}
			return 1
		})
		return nil
	}); err != nil {
		return nil, errors.Join(fmt.Errorf("guard broker commits: %w", err), conn.Close(), db.Close())
	}
	if err := b.openQueues(ctx); err != nil {
		return nil, errors.Join(err, conn.Close(), db.Close())
	}
	go b.write()
	go b.runRetries()
	return b, nil
}

// databaseError adds the path and explains a lock held by another process.
func databaseError(path string, err error) error {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() & 0xff {
		case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED:
			return fmt.Errorf("broker database %q is already locked: %w", path, err)
		}
	}
	return fmt.Errorf("broker database %q: %w", path, err)
}

func initialize(ctx context.Context, conn *sql.Conn, interval time.Duration) error {
	synchronous := "PRAGMA synchronous=FULL"
	if interval > 0 {
		synchronous = "PRAGMA synchronous=NORMAL"
	}
	for _, pragma := range []string{
		"PRAGMA busy_timeout=0",
		"PRAGMA locking_mode=EXCLUSIVE",
		"PRAGMA fullfsync=1",
		// Each operation of a batch has a savepoint. Keeping their journal in memory
		// avoids a file write for every modified page.
		"PRAGMA temp_store=MEMORY",
		synchronous,
	} {
		if _, err := conn.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("set %s: %w", pragma, err)
		}
	}
	// BEGIN IMMEDIATE acquires the exclusive lock even for an existing schema.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("lock broker database: %w", err)
	}
	version, err := checkFormat(ctx, tx)
	if err != nil {
		return errors.Join(fmt.Errorf("check broker database format: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return errors.Join(fmt.Errorf("initialize broker schema: %w", err), tx.Rollback())
	}
	if version != schemaVersion {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schemaVersion)); err != nil {
			return errors.Join(fmt.Errorf("set broker database format version: %w", err), tx.Rollback())
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit broker schema: %w", err)
	}
	var journalMode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&journalMode); err != nil {
		return fmt.Errorf("enable broker WAL: %w", err)
	}
	if journalMode != "wal" {
		return fmt.Errorf("enable broker WAL: SQLite returned journal mode %q", journalMode)
	}
	if interval > 0 {
		if _, err := conn.ExecContext(ctx, "PRAGMA wal_autocheckpoint=0"); err != nil {
			return fmt.Errorf("disable automatic broker WAL checkpoints: %w", err)
		}
	}
	return nil
}

// Close stops admission, drains accepted writes and releases the database lock.
func (b *Broker) Close() error {
	b.closeOnce.Do(func() {
		b.closeErr = b.closeQueues()
		close(b.closing)
		b.admission.Lock()
		close(b.pending)
		b.admission.Unlock()
		<-b.done
		if b.options.SyncInterval > 0 {
			if err := b.checkpoint(); err != nil {
				b.options.Logger.Warn("broker WAL checkpoint failed", "error", err)
				b.closeErr = errors.Join(b.closeErr, err)
			}
		}
		b.closeErr = errors.Join(b.closeErr, b.conn.Close(), b.db.Close())
	})
	return b.closeErr
}

// Stats returns the latest committed queue counts and writer failure totals.
func (b *Broker) Stats() Stats {
	b.queues.mu.Lock()
	defer b.queues.mu.Unlock()
	queues := make(map[string]QueueStats, len(b.queues.byName))
	for name, queue := range b.queues.byName {
		queues[name] = queue.stats
	}
	return Stats{Queues: queues, Commits: b.commits.Load(), CommitErrors: b.commitErrors.Load(), CheckpointFailures: b.checkpointFailures.Load()}
}

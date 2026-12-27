package broker

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func openTestBroker(t *testing.T, options Options) *Broker {
	t.Helper()
	if options.Path == "" {
		options.Path = filepath.Join(t.TempDir(), "broker.sqlite")
	}
	b, err := Open(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
}

func insert(body any) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO goqite(queue, body) VALUES ('test', ?)", body)
		return err
	}
}

func expectCount(t *testing.T, b *Broker, want int) {
	t.Helper()
	var count int
	err := b.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT count(*) FROM goqite").Scan(&count)
	}, nil)
	if err != nil || count != want {
		t.Fatalf("row count = %d, error = %v, want %d", count, err, want)
	}
}

func TestOpenPermissionsAndExclusiveLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "broker ?#.sqlite")
	b := openTestBroker(t, Options{Path: path, SyncInterval: time.Hour})
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("file mode = %o, want 600", mode)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	second, err := Open(ctx, Options{Path: path})
	if second != nil {
		_ = second.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "already locked") {
		t.Fatalf("second Open error = %v", err)
	}

	for pragma, want := range map[string]string{
		"locking_mode": "exclusive", "journal_mode": "wal", "fullfsync": "1",
		"synchronous": "1", "wal_autocheckpoint": "0",
	} {
		var got string
		err := b.conn.QueryRowContext(ctx, "PRAGMA "+pragma).Scan(&got)
		if err != nil || got != want {
			t.Errorf("%s = %q, error = %v, want %q", pragma, got, err, want)
		}
	}
}

func TestCommitSurvivesReopen(t *testing.T) {
	b := openTestBroker(t, Options{})
	if err := b.do(context.Background(), insert([]byte("committed")), nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openTestBroker(t, Options{Path: b.options.Path})
	expectCount(t, reopened, 1)
}

func submit(b *Broker, ctx context.Context, run func(context.Context, *sql.Tx) error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- b.do(ctx, run, nil) }()
	return result
}

func pauseWriter(t *testing.T, b *Broker) func() {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unpause := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unpause)
	result := submit(b, context.Background(), func(context.Context, *sql.Tx) error {
		close(started)
		<-release
		return nil
	})
	<-started
	return func() {
		unpause()
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
}

func waitPending(t *testing.T, b *Broker, count int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(b.pending) != count {
		if time.Now().After(deadline) {
			t.Fatalf("pending = %d, want %d", len(b.pending), count)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestBatchIsolatesErrorAndPanic(t *testing.T) {
	b := openTestBroker(t, Options{MaxPending: 4})
	resume := pauseWriter(t, b)
	ctx := context.Background()
	expected := errors.New("operation failed")
	failed := submit(b, ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := insert([]byte("failed"))(ctx, tx); err != nil {
			return err
		}
		return expected
	})
	panicked := submit(b, ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := insert([]byte("panicked"))(ctx, tx); err != nil {
			return err
		}
		panic("test panic")
	})
	success := submit(b, ctx, insert([]byte("success")))
	waitPending(t, b, 3)
	resume()
	if err := <-failed; !errors.Is(err, expected) {
		t.Errorf("failed operation error = %v", err)
	}
	if err := <-panicked; err == nil || !strings.Contains(err.Error(), "test panic") {
		t.Errorf("panicked operation error = %v", err)
	}
	if err := <-success; err != nil {
		t.Error(err)
	}
	expectCount(t, b, 1)
}

func TestDatabaseFullAbortsBatch(t *testing.T) {
	b := openTestBroker(t, Options{MaxPending: 4})
	ctx := context.Background()
	err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var pages int
		if err := tx.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", pages))
		return err
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	resume := pauseWriter(t, b)
	first := submit(b, ctx, insert([]byte("before full")))
	waitPending(t, b, 1)
	var retryErr error
	full := submit(b, ctx, func(ctx context.Context, tx *sql.Tx) error {
		err := insert(make([]byte, 1<<20))(ctx, tx)
		if err != nil {
			retryErr = insert([]byte("implicit commit"))(ctx, tx)
		}
		return err
	})
	waitPending(t, b, 2)
	last := submit(b, ctx, insert([]byte("after full")))
	waitPending(t, b, 3)
	resume()
	for i, result := range []<-chan error{first, full, last} {
		err := <-result
		var sqliteErr *sqlite.Error
		if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_FULL {
			t.Errorf("operation %d error = %v, want SQLITE_FULL", i, err)
		}
	}
	if retryErr == nil {
		t.Error("write after automatic rollback succeeded")
	}
	expectCount(t, b, 0)
	if err := b.do(ctx, insert([]byte("next batch")), nil); err != nil {
		t.Fatal(err)
	}
	expectCount(t, b, 1)
}

func TestCommitFailureAbortsBatch(t *testing.T) {
	b := openTestBroker(t, Options{MaxPending: 2})
	ctx := context.Background()
	if _, err := b.conn.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		t.Fatal(err)
	}
	err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			CREATE TABLE parent (id INTEGER PRIMARY KEY);
			CREATE TABLE child (parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
		`)
		return err
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	resume := pauseWriter(t, b)
	first := submit(b, ctx, insert([]byte("valid")))
	waitPending(t, b, 1)
	second := submit(b, ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO child(parent_id) VALUES (1)")
		return err
	})
	waitPending(t, b, 2)
	resume()
	for i, result := range []<-chan error{first, second} {
		err := <-result
		var sqliteErr *sqlite.Error
		if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY ||
			!strings.Contains(err.Error(), "commit broker batch") {
			t.Errorf("operation %d error = %v, want commit foreign key violation", i, err)
		}
	}
	expectCount(t, b, 0)
}

func TestCanceledQueuedOperation(t *testing.T) {
	b := openTestBroker(t, Options{})
	resume := pauseWriter(t, b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := submit(b, ctx, insert([]byte("canceled")))
	waitPending(t, b, 1)
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Errorf("operation error = %v", err)
	}
	resume()
	expectCount(t, b, 0)
}

func TestCanceledStartedOperationWaitsForCommit(t *testing.T) {
	b := openTestBroker(t, Options{})
	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := submit(b, ctx, func(ctx context.Context, tx *sql.Tx) error {
		close(started)
		<-release
		return insert([]byte("committed"))(ctx, tx)
	})
	<-started
	cancel()
	select {
	case err := <-result:
		t.Errorf("operation returned before commit: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if t.Failed() {
		return
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	expectCount(t, b, 1)
}

func TestConcurrentCloseDrainsWrites(t *testing.T) {
	b := openTestBroker(t, Options{MaxPending: 1})
	resume := pauseWriter(t, b)
	ctx := context.Background()
	accepted := submit(b, ctx, insert([]byte("accepted")))
	filler := make([]<-chan error, cap(b.pending)-1)
	for i := range filler {
		filler[i] = submit(b, ctx, func(context.Context, *sql.Tx) error { return nil })
	}
	waitPending(t, b, cap(b.pending))
	contending := submit(b, ctx, insert([]byte("contending")))
	var closers sync.WaitGroup
	for range 4 {
		closers.Go(func() {
			if err := b.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	<-b.closing
	if err := <-contending; !errors.Is(err, ErrClosed) {
		t.Errorf("contending write error = %v", err)
	}
	resume()
	if err := <-accepted; err != nil {
		t.Error(err)
	}
	for _, result := range filler {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	closers.Wait()
	if err := b.do(ctx, insert([]byte("closed")), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("closed write error = %v", err)
	}
	expectCount(t, openTestBroker(t, Options{Path: b.options.Path}), 1)
}

func TestZeroSyncIntervalUsesFull(t *testing.T) {
	b := openTestBroker(t, Options{})
	var synchronous int
	err := b.conn.QueryRowContext(context.Background(), "PRAGMA synchronous").Scan(&synchronous)
	if err != nil || synchronous != 2 {
		t.Fatalf("synchronous = %d, error = %v, want FULL (2)", synchronous, err)
	}
}

func TestCheckpointErrorIsLoggedAndCounted(t *testing.T) {
	var logs bytes.Buffer
	b, err := Open(context.Background(), Options{
		Path: filepath.Join(t.TempDir(), "checkpoint.sqlite"), SyncInterval: time.Hour,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); !errors.Is(err, sql.ErrConnDone) || !strings.Contains(err.Error(), "checkpoint broker WAL") {
		t.Fatalf("Close = %v, want checkpoint error", err)
	}
	if got := b.Stats().CheckpointFailures; got != 1 {
		t.Errorf("checkpoint failures = %d, want 1", got)
	}
	if !strings.Contains(logs.String(), "broker WAL checkpoint failed") {
		t.Errorf("checkpoint log = %q", logs.String())
	}
}

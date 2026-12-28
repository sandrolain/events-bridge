package broker

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func versionDB(t *testing.T, path string, statements ...string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("execute %q: %v", statement, err)
		}
	}
}

func versionRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path) // #nosec G304 -- test-controlled path
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func versionCopy(t *testing.T, src, dst string) {
	t.Helper()
	data := versionRead(t, src)
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func versionNumber(t *testing.T, path string) (int, string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	var version int
	var mode string
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	return version, mode
}

func versionCurrentLayout() string {
	return `CREATE TABLE goqite (
		id text primary key default ('m_' || lower(hex(randomblob(16)))),
		created text not null default (strftime('%Y-%m-%dT%H:%M:%fZ')),
		updated text not null default (strftime('%Y-%m-%dT%H:%M:%fZ')),
		queue text not null, body blob not null,
		timeout text not null default (strftime('%Y-%m-%dT%H:%M:%fZ')),
		received integer not null default 0, priority integer not null default 0
	) STRICT`
}

func TestVersionNewDatabaseAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new.db")
	b, err := Open(context.Background(), Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	version, mode := versionNumber(t, path)
	if version != schemaVersion || mode != "wal" {
		t.Fatalf("version/mode = %d/%q, want %d/wal", version, mode, schemaVersion)
	}
	reopened, err := Open(context.Background(), Options{Path: path})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestVersionFixturesMigrateAndPersist(t *testing.T) {
	fixtures := []struct {
		name string
		want map[string]QueueStats
	}{
		{"v0-closed.db", map[string]QueueStats{"worker/events": {Pending: 2, Delayed: 1}, "strict/events": {Pending: 2, Dead: 1}}},
		{"v0-crash.db", map[string]QueueStats{"worker/events": {Pending: 2, Delayed: 1}, "strict/events": {Pending: 2, Dead: 1}}},
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			// These pre-versioning user_version=0 fixtures were made by a clean close and by copying the database and WAL while the broker was open.
			path := filepath.Join(t.TempDir(), "fixture.db")
			versionCopy(t, filepath.Join("testdata", fixture.name), path)
			if fixture.name == "v0-crash.db" {
				versionCopy(t, filepath.Join("testdata", "v0-crash.db-wal"), path+"-wal")
			}
			subs := []Subscription{{Pipeline: "worker", Topic: "events"}, {Pipeline: "strict", Topic: "events", MaxDeliveries: 1}}
			b, err := Open(context.Background(), Options{Path: path, Subscriptions: subs})
			if err != nil {
				t.Fatal(err)
			}
			for queue, want := range fixture.want {
				expectQueue(t, b, queue, want)
			}
			for _, pipeline := range []string{"worker", "strict"} {
				consumer, err := b.Consumer(pipeline, "events")
				if err != nil {
					t.Fatal(err)
				}
				bodies := make(map[string]bool, 2)
				for range 2 {
					d, err := consumer.Receive(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					if body := string(d.Body); body != "event-2" && body != "event-3" {
						t.Fatalf("pending body = %q", body)
					}
					bodies[string(d.Body)] = true
					if err := d.Ack(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				if !bodies["event-2"] || !bodies["event-3"] {
					t.Fatalf("pending bodies = %v, want event-2 and event-3", bodies)
				}
			}
			dead, err := b.DeadEvents(context.Background(), "strict", "events", 10, 0)
			if err != nil || len(dead) != 1 || string(dead[0].Body) != "event-1" || dead[0].Attempts != 1 {
				t.Fatalf("dead events = %#v, %v", dead, err)
			}
			var delayed int
			if err := b.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
				return tx.QueryRowContext(ctx, "SELECT count(*) FROM goqite WHERE queue = 'worker/events/retry' AND body = ?", []byte("event-1")).Scan(&delayed)
			}, nil); err != nil {
				t.Fatal(err)
			}
			if delayed != 1 {
				t.Fatalf("delayed worker event count = %d, want 1", delayed)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			if version, _ := versionNumber(t, path); version != schemaVersion {
				t.Fatalf("migrated version = %d", version)
			}
			reopened, err := Open(context.Background(), Options{Path: path, Subscriptions: subs})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := reopened.Close(); err != nil {
					t.Error(err)
				}
			}()
			if err := reopened.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
				return tx.QueryRowContext(ctx, "SELECT count(*) FROM goqite WHERE queue = 'worker/events/retry' AND body = ?", []byte("event-1")).Scan(&delayed)
			}, nil); err != nil || delayed != 1 {
				t.Fatalf("reopened delayed count = %d, %v", delayed, err)
			}
			persisted, err := reopened.DeadEvents(context.Background(), "strict", "events", 10, 0)
			if err != nil || len(persisted) != 1 || string(persisted[0].Body) != "event-1" || persisted[0].Attempts != 1 {
				t.Fatalf("reopened dead events = %#v, %v", persisted, err)
			}
		})
	}
}

func TestFormatRefusalsPreserveFiles(t *testing.T) {
	cases := []struct {
		name, reason string
		version      int
		statements   []string
	}{
		{"newer-version", "newer than supported", 2, []string{versionCurrentLayout()}},
		{"negative-version", "unsupported database format version -1", -1, []string{versionCurrentLayout()}},
		{"zero-unrelated-only", "unknown layout", 0, []string{"CREATE TABLE unrelated (id INTEGER)", "PRAGMA user_version=0"}},
		{"one-unrelated-only", "unknown layout", 1, []string{"CREATE TABLE unrelated (id INTEGER)", "PRAGMA user_version=1"}},
		{"missing-column", "unknown layout", 1, []string{"CREATE TABLE goqite (id text primary key) STRICT"}},
		{"extra-column", "unknown layout", 1, []string{versionCurrentLayout() + "; ALTER TABLE goqite ADD COLUMN extra text"}},
		{"non-strict", "unknown layout", 1, []string{strings.Replace(versionCurrentLayout(), " STRICT", "", 1)}},
		{"empty-version-one", "unknown layout", 1, nil},
	}
	for _, tc := range cases {
		for _, withWAL := range []bool{false, true} {
			label := "closed"
			if withWAL {
				label = "wal"
			}
			t.Run(tc.name+"/"+label, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "refused.db")
				if tc.name == "empty-version-one" {
					if err := os.WriteFile(path, nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				if len(tc.statements) > 0 {
					versionDB(t, path, tc.statements...)
				}
				if tc.version != 0 {
					versionDB(t, path, "PRAGMA user_version="+strconv.Itoa(tc.version))
				}
				if withWAL {
					walSource := path + ".source"
					versionCopy(t, path, walSource)
					db, err := sql.Open("sqlite", walSource)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
						t.Fatal(err)
					}
					if _, err := db.Exec("PRAGMA wal_autocheckpoint=0"); err != nil {
						t.Fatal(err)
					}
					if _, err := db.Exec("CREATE TABLE wal_marker (value INTEGER)"); err != nil {
						t.Fatal(err)
					}
					versionCopy(t, walSource, path)
					versionCopy(t, walSource+"-wal", path+"-wal")
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
				}
				mainBefore := versionRead(t, path)
				var walBefore []byte
				if withWAL {
					walBefore = versionRead(t, path+"-wal")
				}
				_, err := Open(context.Background(), Options{Path: path})
				if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), tc.reason) {
					t.Fatalf("Open error = %v, want path and %q", err, tc.reason)
				}
				if got := versionRead(t, path); !bytes.Equal(got, mainBefore) {
					t.Fatal("database bytes changed after refusal")
				}
				if withWAL {
					if got := versionRead(t, path+"-wal"); !bytes.Equal(got, walBefore) {
						t.Fatal("WAL bytes changed after refusal")
					}
				} else if data, readErr := os.ReadFile(path + "-wal"); readErr == nil && len(data) > 0 { // #nosec G304 -- test-controlled path
					t.Fatal("refusal left non-empty WAL")
				} else if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
					t.Fatal(readErr)
				}
			})
		}
	}
}

// A crash can leave the newer version only in the WAL, or a closed file in WAL mode.
func TestFormatNewerVersionInWALModePreservesFiles(t *testing.T) {
	for _, tc := range []struct {
		name         string
		closed, link bool
	}{{name: "version-only-in-wal"}, {name: "symlink", link: true}, {name: "closed", closed: true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			source, target := filepath.Join(dir, "source.db"), filepath.Join(dir, "target.db")
			versionCopy(t, filepath.Join("testdata", "v0-closed.db"), source)
			db, err := sql.Open("sqlite", source)
			if err != nil {
				t.Fatal(err)
			}
			db.SetMaxOpenConns(1)
			for _, statement := range []string{"PRAGMA wal_autocheckpoint=0", "PRAGMA user_version=2"} {
				if _, err := db.Exec(statement); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.closed {
				versionCopy(t, source, target)
				versionCopy(t, source+"-wal", target+"-wal")
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.closed {
				versionCopy(t, source, target)
			}
			path := target
			if tc.link {
				path = filepath.Join(dir, "link.db")
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			}
			mainBefore := versionRead(t, target)
			var walBefore []byte
			if !tc.closed {
				walBefore = versionRead(t, target+"-wal")
			}
			b, err := Open(context.Background(), Options{Path: path})
			if err == nil {
				_ = b.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "newer than supported") {
				t.Fatalf("Open error = %v, want newer version", err)
			}
			if !bytes.Equal(versionRead(t, target), mainBefore) {
				t.Fatal("database bytes changed after refusal")
			}
			if !tc.closed && !bytes.Equal(versionRead(t, target+"-wal"), walBefore) {
				t.Fatal("WAL bytes changed after refusal")
			}
		})
	}
}

func TestFormatRollbackJournalRefusalPreservesModeAndBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollback.db")
	versionDB(t, path, "CREATE TABLE unrelated (id INTEGER)", "PRAGMA user_version=0", "PRAGMA journal_mode=DELETE")
	before := versionRead(t, path)
	_, err := Open(context.Background(), Options{Path: path})
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "unknown layout") {
		t.Fatalf("Open error = %v, want path and unknown layout", err)
	}
	if got := versionRead(t, path); !bytes.Equal(got, before) {
		t.Fatal("rollback database bytes changed")
	}
	if _, err := os.Stat(path + "-journal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal stat error = %v, want not exist", err)
	}
	var mode string
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if mode != "delete" {
		t.Fatalf("journal mode = %q, want delete", mode)
	}
}

func TestVersionInterruptedCreation(t *testing.T) {
	for _, wal := range []bool{false, true} {
		name := "zero-byte"
		if wal {
			name = "empty-wal-version-zero"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "interrupted.db")
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if wal {
				db, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				var mode string
				if err := db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				if mode != "wal" {
					t.Fatalf("journal mode = %q", mode)
				}
			}
			b, err := Open(context.Background(), Options{Path: path})
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			if version, mode := versionNumber(t, path); version != schemaVersion || mode != "wal" {
				t.Fatalf("version/mode = %d/%q", version, mode)
			}
		})
	}
}

func TestFormatNonemptyWALWithoutMainRefuses(t *testing.T) {
	for _, emptyMain := range []bool{false, true} {
		name := "missing-main"
		if emptyMain {
			name = "empty-main"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "source.db")
			versionDB(t, source, "CREATE TABLE seed (value INTEGER)")
			db, err := sql.Open("sqlite", source)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("PRAGMA wal_autocheckpoint=0"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("INSERT INTO seed VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(dir, "target.db")
			if emptyMain {
				if err := os.WriteFile(target, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			versionCopy(t, source+"-wal", target+"-wal")
			walBefore := versionRead(t, target+"-wal")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			_, err = Open(context.Background(), Options{Path: target})
			if err == nil || !strings.Contains(err.Error(), target) || !strings.Contains(err.Error(), "-wal file holds data") {
				t.Fatalf("Open error = %v, want path and non-empty WAL reason", err)
			}
			if got := versionRead(t, target+"-wal"); !bytes.Equal(got, walBefore) {
				t.Fatal("WAL bytes changed")
			}
			if emptyMain {
				if got := versionRead(t, target); len(got) != 0 {
					t.Fatal("empty database was modified")
				}
			} else if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("main file stat error = %v, want not exist", err)
			}
		})
	}
}

func TestVersionZeroAllowsExtraObjectsAndRecreatesIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "extended.db")
	versionDB(t, path, versionCurrentLayout(),
		"CREATE INDEX user_extra_idx ON goqite(queue)", "CREATE TABLE user_extra (value TEXT)",
		"CREATE INDEX goqite_queue_priority_created_idx ON goqite(queue, priority DESC, created)",
		"DROP INDEX goqite_queue_priority_created_idx", "PRAGMA user_version=0")
	b, err := Open(context.Background(), Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	}()
	var indexCount, tableCount int
	if err := b.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='goqite_queue_priority_created_idx'").Scan(&indexCount); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='user_extra'").Scan(&tableCount)
	}, nil); err != nil {
		t.Fatal(err)
	}
	if indexCount != 1 || tableCount != 1 {
		t.Fatalf("index/table counts = %d/%d", indexCount, tableCount)
	}
}

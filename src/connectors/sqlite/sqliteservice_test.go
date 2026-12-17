package main

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func newTestService(t *testing.T, path string, queries map[string]QueryConfig, opts ...func(*ServiceConfig)) *SQLiteService {
	t.Helper()
	cfg := &ServiceConfig{Path: path, Timeout: time.Second, MaxRows: 1000, CleanupInterval: time.Hour, Queries: queries}
	for _, opt := range opts {
		opt(cfg)
	}
	svc, err := NewService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc.(*SQLiteService)
}

func TestKeyValueTTLDeleteAndCleanup(t *testing.T) {
	s := newTestService(t, filepath.Join(t.TempDir(), "db", "service.sqlite"), nil)
	ctx := context.Background()
	if err := s.Set(ctx, "a", []byte("one"), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "a", []byte("two"), 0); err != nil {
		t.Fatal(err)
	}
	v, found, err := s.Get(ctx, "a")
	if err != nil || !found || string(v) != "two" {
		t.Fatalf("Get = %q,%v,%v", v, found, err)
	}
	if err = s.Set(ctx, "expired", []byte("x"), time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Millisecond)
	if _, found, err = s.Get(ctx, "expired"); err != nil || found {
		t.Fatalf("expired Get found=%v err=%v", found, err)
	}
	s.cleanup(ctx)
	var count int
	if err = s.writeDB.QueryRow(`SELECT COUNT(*) FROM eb_kv WHERE key='expired'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("cleanup count=%d err=%v", count, err)
	}
	if err = s.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err = s.Delete(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
	if _, found, err = s.Get(ctx, "a"); err != nil || found {
		t.Fatalf("deleted key found=%v err=%v", found, err)
	}
	if s.Set(ctx, "", nil, 0) == nil {
		t.Fatal("empty key accepted")
	}
}

func TestSetRejectsOversizedTTL(t *testing.T) {
	s := newTestService(t, filepath.Join(t.TempDir(), "db.sqlite"), nil)
	err := s.Set(context.Background(), "oversized", []byte("x"), 101*365*24*time.Hour)
	if err == nil || err.Error() != "ttl is too large" {
		t.Fatalf("Set oversized TTL error = %v", err)
	}
}

func TestSQLiteReadOnlyOperationSupport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.sqlite")
	write := newTestService(t, path, nil)
	if write.SupportsOperation("set") != true || write.SupportsOperation("exec") != true {
		t.Fatal("writable service denied write operations")
	}
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}
	read := newTestService(t, path, nil, func(c *ServiceConfig) { c.ReadOnly = true })
	for _, operation := range []string{"set", "delete", "exec"} {
		if read.SupportsOperation(operation) {
			t.Errorf("read-only service supports %q", operation)
		}
	}
	if !read.SupportsOperation("get") || !read.SupportsOperation("query") {
		t.Fatal("read-only service denied read operations")
	}
}

func TestSQLiteReadQueryStatementValidation(t *testing.T) {
	for _, statement := range []string{" VACUUM INTO 'copy.db'", "ATTACH DATABASE 'x' AS x", "PRAGMA user_version", "INSERT INTO x VALUES(1)"} {
		err := validateQueries(map[string]QueryConfig{"unsafe": {Kind: "read", SQL: statement}})
		if err == nil || !strings.Contains(err.Error(), "must start with SELECT, WITH, or VALUES") {
			t.Errorf("accepted unsafe read query %q: %v", statement, err)
		}
	}
	for _, statement := range []string{" select 1", "WITH x AS (SELECT 1) SELECT * FROM x", "VALUES(1)"} {
		if err := validateQueries(map[string]QueryConfig{"ok": {Kind: "read", SQL: statement}}); err != nil {
			t.Errorf("rejected read query %q: %v", statement, err)
		}
	}
}

func TestNamedQueriesAndReadOnlyHandles(t *testing.T) {
	queries := map[string]QueryConfig{
		"add": {Kind: "write", SQL: "INSERT INTO sample(a,b) VALUES(?1,?2)", Params: []string{"b", "a"}},
		"all": {Kind: "read", SQL: "SELECT a,b FROM sample ORDER BY a", Params: []string{}},
	}
	s := newTestService(t, filepath.Join(t.TempDir(), "db.sqlite"), queries)
	if _, err := s.writeDB.Exec(`CREATE TABLE sample(a TEXT,b TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "missing", nil); err == nil {
		t.Fatal("unknown query accepted")
	}
	if _, err := s.Query(context.Background(), "add", map[string]any{"a": "a", "b": "b"}); err == nil {
		t.Fatal("read accepted write query")
	}
	if _, err := s.Exec(context.Background(), "all", nil); err == nil {
		t.Fatal("exec accepted read query")
	}
	if _, err := s.Exec(context.Background(), "add", map[string]any{"a": "a"}); err == nil {
		t.Fatal("missing param accepted")
	}
	if _, err := s.Exec(context.Background(), "add", map[string]any{"a": "a", "b": "b", "extra": 1}); err == nil {
		t.Fatal("extra param accepted")
	}
	got, err := s.Exec(context.Background(), "add", map[string]any{"a": "A", "b": "B"})
	if err != nil || got["rowsAffected"] != int64(1) || got["lastInsertId"] == nil {
		t.Fatalf("Exec=%v,%v", got, err)
	}
	rows, err := s.Query(context.Background(), "all", map[string]any{})
	if err != nil || len(rows) != 1 || rows[0]["a"] != "B" || rows[0]["b"] != "A" {
		t.Fatalf("ordered query rows=%#v err=%v", rows, err)
	}
}

func TestSQLiteExecOmitsLastInsertIDForUpdateAndDelete(t *testing.T) {
	queries := map[string]QueryConfig{
		"update": {Kind: "write", SQL: "UPDATE sample SET value=?1", Params: []string{"value"}},
		"delete": {Kind: "write", SQL: "DELETE FROM sample", Params: []string{}},
	}
	s := newTestService(t, filepath.Join(t.TempDir(), "db.sqlite"), queries, func(c *ServiceConfig) {
		c.Init = []string{"CREATE TABLE sample(value TEXT)"}
	})
	for _, name := range []string{"update", "delete"} {
		params := map[string]any{"value": "changed"}
		if name == "delete" {
			params = map[string]any{}
		}
		result, err := s.Exec(context.Background(), name, params)
		if err != nil {
			t.Fatalf("Exec(%s): %v", name, err)
		}
		if _, ok := result["lastInsertId"]; ok || len(result) != 1 || result["rowsAffected"] == nil {
			t.Errorf("Exec(%s) result = %#v", name, result)
		}
	}
}

func TestInitStatementsCreateNamedQueryTable(t *testing.T) {
	queries := map[string]QueryConfig{
		"add": {Kind: "write", SQL: "INSERT INTO sample(v) VALUES(?1)", Params: []string{"v"}},
		"all": {Kind: "read", SQL: "SELECT v FROM sample", Params: []string{}},
	}
	s := newTestService(t, filepath.Join(t.TempDir(), "db.sqlite"), queries, func(c *ServiceConfig) {
		c.Init = []string{"CREATE TABLE IF NOT EXISTS sample(v TEXT NOT NULL)"}
	})
	if _, err := s.Exec(context.Background(), "add", map[string]any{"v": "ready"}); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(context.Background(), "all", map[string]any{})
	if err != nil || len(rows) != 1 || rows[0]["v"] != "ready" {
		t.Fatalf("rows=%#v err=%v", rows, err)
	}
}

func TestInitStatementsRejectInvalidConfigurationAndRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.sqlite")
	cfg := &ServiceConfig{Path: path, Timeout: time.Second, MaxRows: 10, CleanupInterval: time.Hour, Init: []string{
		"CREATE TABLE should_rollback(v TEXT)", "this is not valid SQL",
	}}
	if _, err := NewService(cfg); err == nil {
		t.Fatal("invalid init statement succeeded")
	}
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='should_rollback'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("rolled back table count=%d err=%v", count, err)
	}

	cfg.Init = []string{"CREATE TABLE sample(v)", "  "}
	if _, err := NewService(cfg); err == nil || !strings.Contains(err.Error(), "init statement 2 is empty") {
		t.Fatalf("blank init statement err=%v", err)
	}
	cfg.Init = []string{"CREATE TABLE sample(v)"}
	cfg.ReadOnly = true
	if _, err := NewService(cfg); err == nil || !strings.Contains(err.Error(), "cannot be used in readOnly mode") {
		t.Fatalf("readOnly init err=%v", err)
	}
}

func TestReadOnlyServiceAndMaxRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.sqlite")
	s := newTestService(t, path, nil)
	_, _ = s.writeDB.Exec(`CREATE TABLE sample(v INTEGER); INSERT INTO sample VALUES(1),(2)`)
	_ = s.Close()
	queries := map[string]QueryConfig{"all": {Kind: "read", SQL: "SELECT v FROM sample", Params: []string{}}, "write": {Kind: "write", SQL: "DELETE FROM sample", Params: []string{}}}
	ro := newTestService(t, path, queries, func(c *ServiceConfig) { c.ReadOnly = true; c.MaxRows = 1 })
	if _, err := ro.Query(context.Background(), "all", nil); err == nil || !strings.Contains(err.Error(), "maxRows") {
		t.Fatalf("maxRows err=%v", err)
	}
	if err := ro.Set(context.Background(), "k", []byte("v"), 0); err == nil || err.Error() != "sqlite service is read-only" {
		t.Fatalf("Set err=%v", err)
	}
	if err := ro.Delete(context.Background(), "k"); err == nil {
		t.Fatal("readOnly Delete succeeded")
	}
	if _, err := ro.Exec(context.Background(), "write", nil); err == nil {
		t.Fatal("readOnly Exec succeeded")
	}
	if _, err := NewService(&ServiceConfig{Path: filepath.Join(t.TempDir(), "absent.sqlite"), ReadOnly: true, Timeout: time.Second, MaxRows: 1, CleanupInterval: time.Second}); err == nil {
		t.Fatal("readOnly missing file accepted")
	}
}

func TestValidationPathsPermissionsAndClose(t *testing.T) {
	for _, q := range []map[string]QueryConfig{
		{"1bad": {Kind: "read", SQL: "SELECT 1"}}, {"ok": {Kind: "read", SQL: " "}}, {"ok": {Kind: "no", SQL: "SELECT 1"}},
		{"ok": {Kind: "read", SQL: "SELECT ?1,?3", Params: []string{"a", "b", "c"}}}, {"ok": {Kind: "read", SQL: "SELECT ?", Params: []string{"a"}}},
		{"ok": {Kind: "read", SQL: "INSERT INTO sample VALUES(1)"}},
		{"ok": {Kind: "read", SQL: "SELECT :a", Params: []string{"a"}}}, {"ok": {Kind: "read", SQL: "SELECT ?1,?2", Params: []string{"a", "a"}}},
	} {
		if err := validateQueries(q); err == nil {
			t.Fatalf("accepted %#v", q)
		}
	}
	for _, p := range []string{"", "file:foo", "abc?mode=ro", "abc#x", "abc\x00x"} {
		if _, err := resolvePath(p); err == nil {
			t.Fatalf("accepted path %q", p)
		}
	}
	dir := filepath.Join(t.TempDir(), "private")
	path := filepath.Join(dir, "db.sqlite")
	s := newTestService(t, path, nil)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("file mode %o", info.Mode().Perm())
	}
	info, err = os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0700 {
		t.Fatalf("dir mode %o", info.Mode().Perm())
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = sql.Open("sqlite", "file:"+path); err != nil {
		t.Fatal(err)
	}
}

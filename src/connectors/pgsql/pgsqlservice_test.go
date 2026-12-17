package main

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fakeRows struct {
	fields []pgconn.FieldDescription
	rows   [][]any
	i      int
	err    error
}

func (r *fakeRows) Next() bool {
	if r.i >= len(r.rows) {
		return false
	}
	r.i++
	return true
}
func (r *fakeRows) Values() ([]any, error)                       { return r.rows[r.i-1], nil }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return r.fields }
func (r *fakeRows) Err() error                                   { return r.err }
func (r *fakeRows) Close()                                       {}

type fakeQueryer struct {
	gotSQL  string
	gotArgs []any
	rows    queryRows
	err     error
}

func (f *fakeQueryer) Query(_ context.Context, sql string, args ...any) (queryRows, error) {
	f.gotSQL, f.gotArgs = sql, args
	return f.rows, f.err
}

func TestValidateQueries(t *testing.T) {
	if err := validateQueries(map[string]QueryConfig{"Lookup": {SQL: "SELECT $1, $2", Params: []string{"a", "b"}}}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []map[string]QueryConfig{
		{"1bad": {SQL: "SELECT 1"}}, {"ok": {SQL: "  "}},
		{"ok": {SQL: "SELECT $1", Params: []string{"a", "b"}}},
		{"ok": {SQL: "SELECT $1, $3", Params: []string{"a", "b", "c"}}},
		{"lookup": {SQL: "SELECT $1, $2", Params: []string{"id", "id"}}},
	} {
		if err := validateQueries(q); err == nil {
			t.Fatalf("expected invalid query config: %#v", q)
		}
	}
}

func TestApplyServiceTLSDisablesFallbacks(t *testing.T) {
	config, err := pgxpool.ParseConfig("postgres://u:p@h/db")
	if err != nil {
		t.Fatal(err)
	}
	if len(config.ConnConfig.Fallbacks) == 0 {
		t.Fatal("expected default sslmode=prefer fallbacks")
	}

	tlsConf := &tls.Config{MinVersion: tls.VersionTLS12}
	applyServiceTLS(config, tlsConf)
	if config.ConnConfig.TLSConfig != tlsConf {
		t.Fatal("TLS config was not applied")
	}
	if len(config.ConnConfig.Fallbacks) != 0 {
		t.Fatalf("TLS fallbacks remain enabled: %#v", config.ConnConfig.Fallbacks)
	}

	unchanged, err := pgxpool.ParseConfig("postgres://u:p@h/db")
	if err != nil {
		t.Fatal(err)
	}
	defaultTLS := unchanged.ConnConfig.TLSConfig
	fallbacks := unchanged.ConnConfig.Fallbacks
	applyServiceTLS(unchanged, nil)
	if unchanged.ConnConfig.TLSConfig != defaultTLS || len(unchanged.ConnConfig.Fallbacks) != len(fallbacks) {
		t.Fatal("nil TLS config changed the connection config")
	}
}

func TestServiceQuery(t *testing.T) {
	fields := []pgconn.FieldDescription{{Name: "value"}}
	q := &fakeQueryer{rows: &fakeRows{fields: fields, rows: [][]any{{[]byte("data")}}}}
	s := &PGSQLService{queryer: q, queries: map[string]QueryConfig{"lookup": {SQL: "SELECT $1, $2", Params: []string{"second", "first"}}}, timeout: 0, maxRows: 1}
	if _, err := s.Query(context.Background(), "missing", nil); err == nil {
		t.Fatal("unknown query accepted")
	}
	if _, err := s.Query(context.Background(), "lookup", map[string]any{"second": 1}); err == nil {
		t.Fatal("missing param accepted")
	}
	if _, err := s.Query(context.Background(), "lookup", map[string]any{"second": 1, "first": 2, "extra": 3}); err == nil {
		t.Fatal("extra param accepted")
	}
	got, err := s.Query(context.Background(), "lookup", map[string]any{"first": 2, "second": 1})
	if err != nil {
		t.Fatal(err)
	}
	if q.gotArgs[0] != 1 || q.gotArgs[1] != 2 {
		t.Fatalf("args not declared order: %#v", q.gotArgs)
	}
	if got[0]["value"] != "data" {
		t.Fatalf("byte conversion: %#v", got)
	}
	q.rows = &fakeRows{fields: fields}
	got, err = s.Query(context.Background(), "lookup", map[string]any{"first": 2, "second": 1})
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty results: %#v %v", got, err)
	}
	q.rows = &fakeRows{fields: fields, rows: [][]any{{1}, {2}}}
	if _, err = s.Query(context.Background(), "lookup", map[string]any{"first": 2, "second": 1}); err == nil {
		t.Fatal("maxRows not enforced")
	}
	providerErr := errors.New("provider")
	q.err = providerErr
	if _, err = s.Query(context.Background(), "lookup", map[string]any{"first": 2, "second": 1}); !errors.Is(err, providerErr) {
		t.Fatalf("provider error not wrapped: %v", err)
	}
}

package main

import (
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestResolveConnString(t *testing.T) {
	secretFile := t.TempDir() + "/conn-string"
	if err := os.WriteFile(secretFile, []byte("postgres://file-user:file-pass@localhost/filedb\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PGSQL_TEST_CONN_STRING", "postgres://env-user:env-pass@localhost/envdb")
	t.Setenv("PGSQL_TEST_CONN_STRING_EMPTY", "")

	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "environment", value: "env:PGSQL_TEST_CONN_STRING", want: "postgres://env-user:env-pass@localhost/envdb"},                                       //nolint:gosec // test credentials
		{name: "file", value: "file:" + secretFile, want: "postgres://file-user:file-pass@localhost/filedb"},                                                   //nolint:gosec // test credentials
		{name: "literal", value: "postgres://literal-user:literal-pass@localhost/literaldb", want: "postgres://literal-user:literal-pass@localhost/literaldb"}, //nolint:gosec // test credentials
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveConnString(tt.value)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("resolved connString = %q, want %q", got, tt.want)
			}
			if _, err := pgxpool.ParseConfig(got); err != nil {
				t.Fatalf("resolved connString does not build pool config: %v", err)
			}
		})
	}

	if _, err := resolveConnString("env:PGSQL_TEST_CONN_STRING_EMPTY"); err == nil || !strings.Contains(err.Error(), "connString") {
		t.Fatalf("empty reference error = %v, want connString field name", err)
	}
	if _, err := NewSource(&SourceConfig{ConnString: "env:PGSQL_TEST_CONN_STRING_EMPTY", Table: "events"}); err == nil || !strings.Contains(err.Error(), "connString") {
		t.Fatalf("source constructor error = %v, want connString field name", err)
	}
	if _, err := NewRunner(&RunnerConfig{ConnString: "env:PGSQL_TEST_CONN_STRING_EMPTY", Table: "events"}); err == nil || !strings.Contains(err.Error(), "connString") {
		t.Fatalf("runner constructor error = %v, want connString field name", err)
	}
}

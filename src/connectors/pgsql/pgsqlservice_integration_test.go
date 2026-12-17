//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestPGSQLServiceNamedQueryAndParameterSafety(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, connString)
	require.NoError(t, err)
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS pgsql_service_values (value text)`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `TRUNCATE pgsql_service_values`)
	require.NoError(t, err)
	defer conn.Exec(context.Background(), `DROP TABLE IF EXISTS pgsql_service_values`)
	hostile := `x'; DROP TABLE pgsql_service_values; --`
	_, err = conn.Exec(ctx, `INSERT INTO pgsql_service_values(value) VALUES ($1)`, hostile)
	require.NoError(t, err)
	svc, err := NewService(&ServiceConfig{ConnString: connString, Timeout: 5 * time.Second, MaxConns: 4, MinConns: 0, MaxRows: 100, Queries: map[string]QueryConfig{
		"lookup": {SQL: `SELECT value FROM pgsql_service_values WHERE value = $1`, Params: []string{"value"}},
	}})
	require.NoError(t, err)
	defer svc.Close()
	got, err := svc.(*PGSQLService).Query(ctx, "lookup", map[string]any{"value": hostile})
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"value": hostile}}, got)
	var exists bool
	require.NoError(t, conn.QueryRow(ctx, `SELECT to_regclass('pgsql_service_values') IS NOT NULL`).Scan(&exists))
	require.True(t, exists)
}

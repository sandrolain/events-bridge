//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestPostgreSQLSourceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := &SourceConfig{ConnString: connString, Table: testTable, MaxConns: 4}
	for i := 1; i <= 2; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		ch, err := source.Produce(ctx, 2)
		require.NoError(t, err)
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("timeout waiting for PostgreSQL listener readiness")
		}
		conn, err := pgx.Connect(ctx, connString)
		require.NoError(t, err)
		name := fmt.Sprintf("rebuild-source-cycle-%d", i)
		_, err = conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s (name, data) VALUES ($1, '{}'::jsonb)", testTable), name)
		require.NoError(t, err)
		select {
		case got := <-ch:
			data, err := got.GetSourceData()
			require.NoError(t, err)
			require.Contains(t, string(data), name)
			require.NoError(t, got.Ack(nil))
		case <-ctx.Done():
			t.Fatal("timeout waiting for PostgreSQL notification")
		}
		require.NoError(t, conn.Close(ctx))
		require.NoError(t, source.Close())
	}
}

func TestPostgreSQLRunnerBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, setupTargetTable(ctx))
	cfg := &RunnerConfig{ConnString: connString, Table: testTargetTable, MaxConns: 4, OtherColumn: "extra_data", BatchSize: 1}
	conn, err := pgx.Connect(ctx, connString)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	for i := 1; i <= 2; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		name := fmt.Sprintf("rebuild-runner-cycle-%d", i)
		data, err := json.Marshal(map[string]any{"name": name, "value": i})
		require.NoError(t, err)
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&testSourceMessage{id: []byte(name), data: data}))))
		var value int
		require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT value FROM %s WHERE name=$1", testTargetTable), name).Scan(&value))
		require.Equal(t, i, value)
		require.NoError(t, runner.Close())
	}
}

func TestPostgreSQLServiceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := &ServiceConfig{ConnString: connString, MaxConns: 4, MaxRows: 10, Timeout: 3 * time.Second, Queries: map[string]QueryConfig{"value": {SQL: "SELECT $1::text AS value", Params: []string{"value"}}}}
	for i := 1; i <= 2; i++ {
		service, err := NewService(cfg)
		require.NoError(t, err)
		rows, err := service.(interface {
			Query(context.Context, string, map[string]any) ([]map[string]any, error)
		}).Query(ctx, "value", map[string]any{"value": fmt.Sprintf("cycle-%d", i)})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, fmt.Sprintf("cycle-%d", i), rows[0]["value"])
		require.NoError(t, service.Close())
	}
}

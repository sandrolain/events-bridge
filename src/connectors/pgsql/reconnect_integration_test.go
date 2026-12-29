//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestPGSQLSourceReconnects(t *testing.T) {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, connString)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	_, err = conn.Exec(ctx, `CREATE TABLE reconnect_events (name text)`)
	require.NoError(t, err)

	source, err := NewSource(&SourceConfig{ConnString: connString, Table: "reconnect_events", MaxConns: 4, MinConns: 1, StrictValidation: true})
	require.NoError(t, err)
	events, err := source.Produce(ctx, 1)
	require.NoError(t, err)

	const listeners = `SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'LISTEN%reconnect_events%'`
	count := func() (n int) {
		require.NoError(t, conn.QueryRow(ctx, listeners).Scan(&n))
		return n
	}
	require.Equal(t, 1, count())
	_, err = conn.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND datname = current_database()`)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return count() == 0 }, 5*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return count() == 1 }, 15*time.Second, 50*time.Millisecond)

	_, err = conn.Exec(ctx, `INSERT INTO reconnect_events VALUES ('after')`)
	require.NoError(t, err)
	select {
	case event := <-events:
		data, err := event.GetData()
		require.NoError(t, err)
		require.Contains(t, string(data), "after")
	case <-time.After(5 * time.Second):
		t.Fatal("no event after the reconnection")
	}
	require.NoError(t, source.Close())
	require.Eventually(t, func() bool { return count() == 0 }, 5*time.Second, 50*time.Millisecond)
}

func TestPGSQLRunnerTimeout(t *testing.T) {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, connString)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	_, err = conn.Exec(ctx, `CREATE TABLE timeout_events (name text)`)
	require.NoError(t, err)
	runner, err := NewRunner(&RunnerConfig{ConnString: connString, Table: "timeout_events", OnConflict: "DO NOTHING", MaxConns: 2, Timeout: 300 * time.Millisecond, StrictValidation: true})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()

	process := func() error {
		return runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&testSourceMessage{data: []byte(`{"name":"x"}`)})))
	}
	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `LOCK TABLE timeout_events IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	started := time.Now()
	require.ErrorIs(t, process(), context.DeadlineExceeded)
	require.Less(t, time.Since(started), 3*time.Second)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, process())
}

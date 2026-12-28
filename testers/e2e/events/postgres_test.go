//go:build e2e

package eventse2e

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/testers/e2e/internal/bridgefixture"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestPostgreSQLPipeline(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_POSTGRES_E2E") != "1" {
		t.Skip("run through task test-e2e-postgresql")
	}

	ctx := t.Context()
	pg, err := postgres.Run(ctx, "postgres:17.12",
		postgres.WithDatabase("events_bridge_e2e"),
		postgres.WithUsername("events_bridge"),
		postgres.WithPassword("events_bridge"),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		started := time.Now()
		require.NoError(t, pg.Terminate(context.Background()))
		t.Logf("PostgreSQL fixture cleanup completed in %s", time.Since(started))
	})

	connString, err := pg.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	var db *pgx.Conn
	var connectErr error
	readinessStarted := time.Now()
	require.Eventually(t, func() bool {
		db, connectErr = pgx.Connect(ctx, connString)
		if connectErr != nil {
			return false
		}
		if connectErr = db.Ping(ctx); connectErr != nil {
			_ = db.Close(context.Background())
			db = nil
			return false
		}
		return true
	}, 30*time.Second, 100*time.Millisecond, "PostgreSQL did not accept connections: %v", connectErr)
	require.NoError(t, connectErr)
	t.Logf("PostgreSQL accepted SQL connections in %s", time.Since(readinessStarted))
	t.Cleanup(func() { require.NoError(t, db.Close(context.Background())) })
	const table = "events_bridge_e2e_records"
	_, err = db.Exec(ctx, `CREATE TABLE `+table+` (id text PRIMARY KEY, value text NOT NULL)`)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = db.Exec(context.Background(), `DROP TABLE IF EXISTS `+table) })

	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	runDir := t.TempDir()
	binDir := filepath.Join(runDir, "bin")
	buildCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	require.NoError(t, bridgefixture.Build(buildCtx, root, binDir, filepath.Join(runDir, "tmp"), "http", "jsonata", "pgsql"))

	address := httpAddress(t)
	jsonRunner := transform(`{"id": id, "value": $uppercase(value)}`)
	pgRunner := connectors.RunnerConfig{
		Type: "pgsql",
		Options: map[string]any{
			"connString": connString, "table": table, "onConflict": "DO UPDATE",
			"conflictColumns": "id", "batchSize": 1,
		},
	}
	startBridge(t, filepath.Join(binDir, "events-bridge"), config.Config{
		Source: connectors.SourceConfig{Type: "http", Reply: true, Options: map[string]any{
			"address": address, "method": "POST", "path": "/events",
		}},
		Runners: []connectors.RunnerConfig{jsonRunner, pgRunner},
	})
	waitHTTPSource(t, address)
	endpoint := "http://" + address + "/events"

	status, _, _ := sendHTTPEvent(t, endpoint, "json", []byte(`{"id":"same-key","value":"first"}`))
	require.Equal(t, http.StatusOK, status)
	status, _, _ = sendHTTPEvent(t, endpoint, "json", []byte(`{"id":"same-key","value":"second"}`))
	require.Equal(t, http.StatusOK, status)

	var value string
	var count int
	require.NoError(t, db.QueryRow(ctx, `SELECT value FROM `+table+` WHERE id=$1`, "same-key").Scan(&value))
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE id=$1`, "same-key").Scan(&count))
	require.Equal(t, "SECOND", value)
	require.Equal(t, 1, count)

	status, _, _ = sendHTTPEvent(t, endpoint, "json", []byte(`{"id":"same-key","value":`))
	require.Equal(t, http.StatusInternalServerError, status)
	require.NoError(t, db.QueryRow(ctx, `SELECT value FROM `+table+` WHERE id=$1`, "same-key").Scan(&value))
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE id=$1`, "same-key").Scan(&count))
	require.Equal(t, "SECOND", value)
	require.Equal(t, 1, count)
}

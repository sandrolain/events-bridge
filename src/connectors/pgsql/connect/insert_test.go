package dbstore

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var (
	testDB        *pgxpool.Pool
	testTerminate func()
)

func setupPostgresContainer(t *testing.T) (container *postgres.PostgresContainer, db *pgxpool.Pool, terminate func()) {
	ctx := context.Background()
	container, err := postgres.Run(ctx, "postgres:17.12",
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("testuser"),
		postgres.WithPassword("testpass"),
	)
	if t != nil {
		require.NoError(t, err)
	} else if err != nil {
		panic(err)
	}

	host, err := container.Host(ctx)
	if t != nil {
		require.NoError(t, err)
	} else if err != nil {
		panic(err)
	}
	port, err := container.MappedPort(ctx, "5432/tcp")
	if t != nil {
		require.NoError(t, err)
	} else if err != nil {
		panic(err)
	}

	dsn := fmt.Sprintf("postgres://testuser:testpass@%s:%s/testdb?sslmode=disable", host, port.Port())
	pool, err := pgxpool.New(ctx, dsn)
	if t != nil {
		require.NoError(t, err)
	} else if err != nil {
		panic(err)
	}

	// Wait for DB to be ready
	for i := 0; i < 10; i++ {
		err = pool.Ping(ctx)
		if err == nil {
			break
		}
		time.Sleep(1 * time.Second)
	}
	if t != nil {
		require.NoError(t, err)
	} else if err != nil {
		panic(err)
	}

	return container, pool, func() {
		pool.Close()
		if err := container.Terminate(ctx); err != nil {
			if t != nil {
				t.Logf("failed to terminate container: %v", err)
			}
		}
	}
}

func TestMain(m *testing.M) {
	// The tests need a container engine for PostgreSQL. Without one, the package is skipped with a reason.
	if err := exec.Command("docker", "info").Run(); err != nil {
		fmt.Fprintf(os.Stderr, "SKIP pgsql connect tests: no reachable container engine (%v); start Docker and rerun\n", err)
		os.Exit(0)
	}
	_, db, terminate := setupPostgresContainer(nil)
	testDB = db
	testTerminate = terminate
	code := m.Run()
	testTerminate()
	os.Exit(code)
}

func createTestTable(t *testing.T, db *pgxpool.Pool) {
	if _, err := db.Exec(context.Background(), `DROP TABLE IF EXISTS test_records`); err != nil {
		t.Logf("failed to drop table: %v", err)
	}
	_, err := db.Exec(context.Background(), `
		CREATE TABLE test_records (
			id SERIAL PRIMARY KEY,
			name TEXT NOT NULL,
			age INTEGER,
			active BOOLEAN,
			meta JSONB
		)
	`)
	require.NoError(t, err)
}

func TestInsertRecordSingleAndBatch(t *testing.T) {
	createTestTable(t, testDB)

	args := InsertRecordArgs{
		TableName:    "test_records",
		BatchRecords: []Record{{"name": "Alice", "age": 30, "active": true}},
	}
	err := InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	// Batch insert
	batch := []Record{
		{"name": "Bob", "age": 25, "active": false},
		{"name": "Carol", "age": 40, "active": true},
	}
	args.BatchRecords = batch
	err = InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	// Check all records
	rows, err := testDB.Query(context.Background(), "SELECT name, age, active FROM test_records ORDER BY id")
	require.NoError(t, err)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		var age int
		var active bool
		require.NoError(t, rows.Scan(&name, &age, &active))
		names = append(names, name)
	}
	require.ElementsMatch(t, []string{"Alice", "Bob", "Carol"}, names)
}

func TestInsertRecordOtherColumnJSONB(t *testing.T) {
	createTestTable(t, testDB)

	record := Record{
		"name":   "Dario",
		"age":    22,
		"active": true,
		"extra1": "foo",
		"extra2": 123,
	}
	args := InsertRecordArgs{
		TableName:    "test_records",
		OtherColumn:  "meta",
		BatchRecords: []Record{record},
	}
	err := InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	// Check meta column
	row := testDB.QueryRow(context.Background(), "SELECT meta FROM test_records WHERE name = 'Dario'")
	var metaRaw []byte
	require.NoError(t, row.Scan(&metaRaw))
	var meta map[string]interface{}
	require.NoError(t, json.Unmarshal(metaRaw, &meta))
	require.Equal(t, "foo", meta["extra1"])
	require.Equal(t, float64(123), meta["extra2"])
}

func TestInsertRecordOnConflictAndBatch(t *testing.T) {
	createTestTable(t, testDB)

	// Insert initial record
	args := InsertRecordArgs{
		TableName:    "test_records",
		BatchRecords: []Record{{"name": "Eve", "age": 50, "active": true}},
	}
	err := InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	// Insert with conflict (same name, but name is not unique, so add constraint)
	_, err = testDB.Exec(context.Background(), "CREATE UNIQUE INDEX unique_name ON test_records(name)")
	require.NoError(t, err)

	args.BatchRecords = []Record{{"name": "Eve", "age": 51, "active": false}}
	args.OnConflict = DoNothing
	args.ConflictColumns = "name"
	err = InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	// Should not update
	row := testDB.QueryRow(context.Background(), "SELECT age, active FROM test_records WHERE name = 'Eve'")
	var age int
	var active bool
	require.NoError(t, row.Scan(&age, &active))
	require.Equal(t, 50, age)
	require.Equal(t, true, active)

	// Now test DO UPDATE
	args.OnConflict = DoUpdate
	args.ConflictColumns = "name"
	args.BatchRecords = []Record{{"name": "Eve", "age": 60, "active": false}}
	err = InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	row = testDB.QueryRow(context.Background(), "SELECT age, active FROM test_records WHERE name = 'Eve'")
	require.NoError(t, row.Scan(&age, &active))
	require.Equal(t, 60, age)
	require.Equal(t, false, active)
}

func TestInsertRecordBatchSize(t *testing.T) {
	createTestTable(t, testDB)
	batch := make([]Record, 0, 150)
	for i := 0; i < 150; i++ {
		batch = append(batch, Record{
			"name":   fmt.Sprintf("User%d", i),
			"age":    20 + i%10,
			"active": i%2 == 0,
		})
	}
	args := InsertRecordArgs{
		TableName:    "test_records",
		BatchRecords: batch,
		BatchSize:    50,
	}
	err := InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	var count int
	row := testDB.QueryRow(context.Background(), "SELECT COUNT(*) FROM test_records")
	require.NoError(t, row.Scan(&count))
	require.Equal(t, 150, count)
}

func TestInsertRecordNullAndTypes(t *testing.T) {
	createTestTable(t, testDB)
	record := Record{
		"name":   "NullTest",
		"age":    nil,
		"active": false,
	}
	args := InsertRecordArgs{
		TableName:    "test_records",
		BatchRecords: []Record{record},
	}
	err := InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)

	row := testDB.QueryRow(context.Background(), "SELECT age FROM test_records WHERE name = 'NullTest'")
	var age *int32
	err = row.Scan(&age)
	require.NoError(t, err)
	require.Nil(t, age)
}

func TestInsertRecordErrorCases(t *testing.T) {
	// Non-existent table
	args := InsertRecordArgs{
		TableName:    "not_exists",
		BatchRecords: []Record{{"foo": 1}},
	}
	err := InsertRecord(context.Background(), testDB, args)
	require.Error(t, err)

	// Empty batch
	args = InsertRecordArgs{
		TableName:    "test_records",
		BatchRecords: nil,
	}
	err = InsertRecord(context.Background(), testDB, args)
	require.NoError(t, err)
}

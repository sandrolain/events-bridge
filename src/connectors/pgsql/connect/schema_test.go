package dbstore

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func execSQL(t *testing.T, db *pgxpool.Pool, query string) {
	t.Helper()
	_, err := db.Exec(context.Background(), query)
	require.NoError(t, err)
}

func columnNames(t *testing.T, db *pgxpool.Pool, table string) []string {
	t.Helper()
	columns, err := fetchTableColumns(context.Background(), db, table)
	require.NoError(t, err)
	names := make([]string, len(columns))
	for i, col := range columns {
		names[i] = col.Name
	}
	return names
}

func TestSameTableNameInAnotherSchema(t *testing.T) {
	ctx := context.Background()
	execSQL(t, testDB, "CREATE SCHEMA schema_other")
	t.Cleanup(func() { execSQL(t, testDB, "DROP SCHEMA schema_other CASCADE") })
	execSQL(t, testDB, "CREATE TABLE schema_other.schema_shared (extra TEXT PRIMARY KEY)")
	t.Cleanup(func() { execSQL(t, testDB, "DROP TABLE IF EXISTS public.schema_shared") })

	exists, err := TableExists(ctx, testDB, TableExistsArgs{TableName: "schema_shared"})
	require.NoError(t, err)
	assert.False(t, exists)
	assert.Empty(t, columnNames(t, testDB, "schema_shared"))

	args := EnsureTableArgs{TableName: "schema_shared", Columns: []ColumnDefinition{{Name: "id", Type: "INTEGER"}}}
	require.NoError(t, EnsureTable(ctx, testDB, args))
	assert.Equal(t, []string{"id"}, columnNames(t, testDB, "schema_shared"))

	args.AutoMigrate = true
	args.Columns = append(args.Columns, ColumnDefinition{Name: "extra", Type: "TEXT"})
	require.NoError(t, EnsureTable(ctx, testDB, args))
	columns, err := fetchTableColumns(ctx, testDB, "schema_shared")
	require.NoError(t, err)
	require.Len(t, columns, 2)
	assert.Equal(t, "extra", columns[1].Name)
	assert.NotContains(t, columns[1].Type, "key=", "primary key of the other table must not leak")
}

func TestTableInLaterSearchPathSchema(t *testing.T) {
	ctx := context.Background()
	execSQL(t, testDB, "CREATE SCHEMA schema_first")
	t.Cleanup(func() { execSQL(t, testDB, "DROP SCHEMA schema_first CASCADE") })
	execSQL(t, testDB, `CREATE TABLE public."Schema_Later" (id INTEGER)`)
	t.Cleanup(func() { execSQL(t, testDB, `DROP TABLE public."Schema_Later"`) })

	config := testDB.Config()
	config.ConnConfig.RuntimeParams["search_path"] = "schema_first,public"
	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(db.Close)

	require.NoError(t, EnsureTable(ctx, db, EnsureTableArgs{
		TableName:   "Schema_Later",
		AutoMigrate: true,
		Columns:     []ColumnDefinition{{Name: "id", Type: "INTEGER"}, {Name: "added", Type: "TEXT"}},
	}))
	assert.Equal(t, []string{"id", "added"}, columnNames(t, db, "Schema_Later"))

	exists, err := TableExists(ctx, db, TableExistsArgs{TableName: "Schema_Later"})
	require.NoError(t, err)
	assert.True(t, exists)
}

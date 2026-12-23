package dbstore

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestGetTableColumnsSeparatesDatabases(t *testing.T) {
	ctx := context.Background()
	const database = "column_cache_other_db"
	_, err := testDB.Exec(ctx, "CREATE DATABASE "+database)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Exec(ctx, "DROP DATABASE IF EXISTS "+database) })

	otherConfig := testDB.Config().Copy()
	otherConfig.ConnConfig.Database = database
	otherDB, err := pgxpool.NewWithConfig(ctx, otherConfig)
	require.NoError(t, err)
	t.Cleanup(otherDB.Close)

	const table = "column_cache_records"
	_, err = testDB.Exec(ctx, "CREATE TABLE "+table+" (first_column TEXT)")
	require.NoError(t, err)
	_, err = otherDB.Exec(ctx, "CREATE TABLE "+table+" (second_column INTEGER)")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = testDB.Exec(ctx, "DROP TABLE IF EXISTS "+table)
		_, _ = otherDB.Exec(ctx, "DROP TABLE IF EXISTS "+table)
		invalidateCachedColumns(table)
	})

	first, err := GetTableColumns(ctx, testDB, table)
	require.NoError(t, err)
	second, err := GetTableColumns(ctx, otherDB, table)
	require.NoError(t, err)
	require.Equal(t, []Column{{Name: "first_column", Type: "text", Nullable: true}}, first)
	require.Equal(t, []Column{{Name: "second_column", Type: "integer", Nullable: true}}, second)
}

func TestInvalidateCachedColumnsRemovesAllPools(t *testing.T) {
	cacheMutex.Lock()
	original := columnCache
	columnCache = make(map[columnCacheKey]CacheEntry)
	cacheMutex.Unlock()
	t.Cleanup(func() {
		cacheMutex.Lock()
		columnCache = original
		cacheMutex.Unlock()
	})

	poolA, poolB := &pgxpool.Pool{}, &pgxpool.Pool{}
	now := time.Now()
	columnCache[columnCacheKey{poolA, "target"}] = CacheEntry{ExpiresAt: now.Add(time.Minute)}
	columnCache[columnCacheKey{poolB, "target"}] = CacheEntry{ExpiresAt: now.Add(time.Minute)}
	columnCache[columnCacheKey{poolA, "other"}] = CacheEntry{ExpiresAt: now.Add(time.Minute)}

	invalidateCachedColumns("target")

	require.Len(t, columnCache, 1)
	_, exists := columnCache[columnCacheKey{poolA, "other"}]
	require.True(t, exists)
}

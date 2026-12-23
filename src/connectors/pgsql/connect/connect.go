package dbstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// columnCache stores column metadata for tables, with expiration.
var (
	columnCache = make(map[columnCacheKey]CacheEntry)
	cacheMutex  sync.RWMutex
)

type columnCacheKey struct {
	pool  *pgxpool.Pool
	table string
}

// ErrInvalidTableName is re
// turned when the table name is empty.
var ErrInvalidTableName = errors.New("table name is required")

// GetTableColumns retrieves columns and their types from the specified PostgreSQL table.
// It uses an in-memory cache to avoid repeated queries for the same table within a 5-minute window.
// If the table name is empty, ErrInvalidTableName is returned.
func GetTableColumns(ctx context.Context, db *pgxpool.Pool, tableName string) ([]Column, error) {
	if tableName == "" {
		return nil, ErrInvalidTableName
	}

	now := time.Now()

	if cols, ok := getCachedColumns(db, tableName, now); ok {
		return cols, nil
	}

	columns, err := fetchTableColumns(ctx, db, tableName)
	if err != nil {
		return nil, err
	}

	cacheMutex.Lock()
	columnCache[columnCacheKey{pool: db, table: tableName}] = CacheEntry{
		Columns:   columns,
		ExpiresAt: now.Add(5 * time.Minute),
	}
	cacheMutex.Unlock()

	return columns, nil
}

// getCachedColumns returns columns from cache if valid
func getCachedColumns(db *pgxpool.Pool, tableName string, now time.Time) ([]Column, bool) {
	cacheMutex.RLock()
	entry, found := columnCache[columnCacheKey{pool: db, table: tableName}]
	cacheMutex.RUnlock()
	if found && now.Before(entry.ExpiresAt) {
		return entry.Columns, true
	}
	return nil, false
}

func invalidateCachedColumns(tableName string) {
	cacheMutex.Lock()
	defer cacheMutex.Unlock()
	for key := range columnCache {
		if key.table == tableName {
			delete(columnCache, key)
		}
	}
}

// fetchTableColumns queries the DB for column metadata, including default and PK info
func fetchTableColumns(ctx context.Context, db *pgxpool.Pool, tableName string) ([]Column, error) {
	return fetchTableColumnsFrom(ctx, db, tableName)
}

type queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func fetchTableColumnsFrom(ctx context.Context, db queryer, tableName string) ([]Column, error) {
	query := `
		SELECT c.column_name, c.data_type, c.is_nullable, c.udt_name, c.column_default, (
			SELECT tc.constraint_type
			 FROM information_schema.key_column_usage kcu
			 JOIN information_schema.table_constraints tc
			   ON tc.constraint_name = kcu.constraint_name
			  AND tc.table_name = c.table_name
			WHERE kcu.column_name = c.column_name
			  AND kcu.table_name = c.table_name
			  AND tc.constraint_type = 'PRIMARY KEY'
			LIMIT 1
		) as column_key
		FROM information_schema.columns c
		WHERE c.table_name = $1
	`
	rows, err := db.Query(ctx, query, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to query table columns: %w", err)
	}
	defer rows.Close()

	var columns []Column
	for rows.Next() {
		var col Column
		var isNullable, udtName, columnDefault, columnKey *string
		if err := rows.Scan(&col.Name, &col.Type, &isNullable, &udtName, &columnDefault, &columnKey); err != nil {
			return nil, fmt.Errorf("failed to scan column data: %w", err)
		}
		col.Nullable = (isNullable != nil && *isNullable == "YES")
		if udtName != nil && strings.HasPrefix(*udtName, "_") {
			col.Type = fmt.Sprintf("%s[]", strings.TrimPrefix(*udtName, "_"))
		}
		if columnDefault != nil {
			col.Type += "|default=" + *columnDefault
		}
		if columnKey != nil {
			col.Type += "|key=" + *columnKey
		}
		columns = append(columns, col)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}
	return columns, nil
}

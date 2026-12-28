package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
)

// schemaVersion is the format version of schema.sql, stored in user_version.
const schemaVersion = 1

type formatQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// checkFormat returns the format version, or an error if this release cannot use the file.
func checkFormat(ctx context.Context, q formatQuerier) (int, error) {
	var version int
	if err := q.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return 0, fmt.Errorf("read database format version: %w", err)
	}
	if version > schemaVersion {
		return 0, fmt.Errorf("database has version %d, newer than supported version %d, written by a newer Events Bridge", version, schemaVersion)
	}
	if version < 0 {
		return 0, fmt.Errorf("unsupported database format version %d", version)
	}
	if version == 0 {
		var objects int
		if err := q.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema").Scan(&objects); err != nil {
			return 0, fmt.Errorf("inspect database schema: %w", err)
		}
		// A new file, or one whose creation was interrupted.
		if objects == 0 {
			return version, nil
		}
	}
	valid, err := hasCurrentLayout(ctx, q)
	if err != nil {
		return 0, err
	}
	if !valid {
		return 0, fmt.Errorf("unknown layout for database version %d", version)
	}
	return version, nil
}

func hasCurrentLayout(ctx context.Context, q formatQuerier) (valid bool, err error) {
	var tableType string
	var strict int
	err = q.QueryRowContext(ctx, `SELECT type, strict FROM pragma_table_list WHERE schema = 'main' AND name = 'goqite'`).Scan(&tableType, &strict)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect goqite table: %w", err)
	}
	if tableType != "table" || strict != 1 {
		return false, nil
	}

	type column struct {
		name       string
		typeName   string
		defaultSQL string
		notNull    int
		primaryKey int
		hidden     int
	}
	const (
		text = "TEXT"
		now  = "strftime('%Y-%m-%dT%H:%M:%fZ')"
	)
	expected := []column{
		{name: "id", typeName: text, defaultSQL: "'m_' || lower(hex(randomblob(16)))", notNull: 1, primaryKey: 1},
		{name: "created", typeName: text, defaultSQL: now, notNull: 1},
		{name: "updated", typeName: text, defaultSQL: now, notNull: 1},
		{name: "queue", typeName: text, notNull: 1},
		{name: "body", typeName: "BLOB", notNull: 1},
		{name: "timeout", typeName: text, defaultSQL: now, notNull: 1},
		{name: "received", typeName: "INTEGER", defaultSQL: "0", notNull: 1},
		{name: "priority", typeName: "INTEGER", defaultSQL: "0", notNull: 1},
	}
	rows, err := q.QueryContext(ctx, `SELECT name, upper(type), coalesce(dflt_value, ''), "notnull", pk, hidden FROM pragma_table_xinfo('goqite') ORDER BY cid`)
	if err != nil {
		return false, fmt.Errorf("inspect goqite columns: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	index := 0
	for rows.Next() {
		var got column
		if err := rows.Scan(&got.name, &got.typeName, &got.defaultSQL, &got.notNull, &got.primaryKey, &got.hidden); err != nil {
			return false, fmt.Errorf("read goqite column: %w", err)
		}
		if index >= len(expected) || got != expected[index] {
			return false, nil
		}
		index++
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("read goqite columns: %w", err)
	}
	return index == len(expected), nil
}

// checkWALFormat checks a database that has a leftover WAL without changing either file.
func checkWALFormat(ctx context.Context, path string) error {
	// SQLite places the WAL next to the target of a symbolic link.
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("resolve broker database path: %w", err)
	}
	walInfo, err := os.Stat(path + "-wal")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect broker WAL: %w", err)
	}
	if walInfo.Size() == 0 {
		return nil
	}

	mainInfo, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) || err == nil && mainInfo.Size() == 0 {
		return errors.New("the -wal file holds data but the database file is missing or empty")
	}
	if err != nil {
		return fmt.Errorf("inspect broker database: %w", err)
	}

	// Closing a read-write connection copies the WAL into the database and removes it,
	// so a file that may be refused is first inspected through a read-only connection.
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return fmt.Errorf("open broker database read-only: %w", err)
	}
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.Join(fmt.Errorf("connect to broker database read-only: %w", err), db.Close())
	}
	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout=0"); err != nil {
		return errors.Join(fmt.Errorf("set read-only broker busy timeout: %w", err), conn.Close(), db.Close())
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return errors.Join(fmt.Errorf("read broker database format: %w", err), conn.Close(), db.Close())
	}
	_, checkErr := checkFormat(ctx, tx)
	if checkErr != nil {
		checkErr = errors.Join(fmt.Errorf("check broker database format: %w", checkErr), tx.Rollback())
	} else if err := tx.Commit(); err != nil {
		checkErr = fmt.Errorf("finish read-only broker format check: %w", err)
	}
	return errors.Join(checkErr, conn.Close(), db.Close())
}

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	_ "modernc.org/sqlite"
)

type QueryConfig struct {
	Kind   string   `mapstructure:"kind" validate:"required,oneof=read write"`
	SQL    string   `mapstructure:"sql" validate:"required"`
	Params []string `mapstructure:"params"`
}

type ServiceConfig struct {
	Path            string                 `mapstructure:"path" validate:"required"`
	ReadOnly        bool                   `mapstructure:"readOnly"`
	Timeout         time.Duration          `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	MaxRows         int                    `mapstructure:"maxRows" default:"1000" validate:"min=1"`
	CleanupInterval time.Duration          `mapstructure:"cleanupInterval" default:"1m" validate:"gt=0"`
	Queries         map[string]QueryConfig `mapstructure:"queries"`
	// Init statements run on every start; make them idempotent (for example, CREATE TABLE IF NOT EXISTS).
	Init []string `mapstructure:"init"`
}

type SQLiteService struct {
	connectors.FaultGuard
	readDB         *sql.DB
	writeDB        *sql.DB
	queries        map[string]QueryConfig
	initStatements []string
	timeout        time.Duration
	maxRows        int
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	closeMu        sync.Mutex
	closed         bool
}

var _ connectors.Service = (*SQLiteService)(nil)
var _ connectors.KeyValueReader = (*SQLiteService)(nil)
var _ connectors.KeyValueWriter = (*SQLiteService)(nil)
var _ connectors.QueryExecutor = (*SQLiteService)(nil)
var _ connectors.CommandExecutor = (*SQLiteService)(nil)
var _ connectors.OperationSupporter = (*SQLiteService)(nil)

var sqliteQueryNamePattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)
var numberedPlaceholderPattern = regexp.MustCompile(`\?([0-9]+)`)
var namedPlaceholderPattern = regexp.MustCompile(`(?::[a-zA-Z_][a-zA-Z0-9_]*|@[a-zA-Z_][a-zA-Z0-9_]*|\$[a-zA-Z_][a-zA-Z0-9_]*)`)

func NewServiceConfig() any { return new(ServiceConfig) }

func NewService(anyCfg any) (connectors.Service, error) {
	cfg, ok := anyCfg.(*ServiceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if cfg.Path == "" {
		return nil, fmt.Errorf("SQLite service path is required")
	}
	if cfg.Timeout <= 0 || cfg.MaxRows < 1 || cfg.CleanupInterval <= 0 {
		return nil, fmt.Errorf("invalid SQLite service limits")
	}
	if cfg.ReadOnly && len(cfg.Init) > 0 {
		return nil, fmt.Errorf("SQLite service init statements cannot be used in readOnly mode")
	}
	for i, statement := range cfg.Init {
		if strings.TrimSpace(statement) == "" {
			return nil, fmt.Errorf("SQLite service init statement %d is empty", i+1)
		}
	}
	if err := validateQueries(cfg.Queries); err != nil {
		return nil, fmt.Errorf("invalid SQLite service queries: %w", err)
	}
	absPath, err := resolvePath(cfg.Path)
	if err != nil {
		return nil, err
	}
	if !cfg.ReadOnly {
		if err := os.MkdirAll(filepath.Dir(absPath), 0700); err != nil {
			return nil, fmt.Errorf("create SQLite service directory: %w", err)
		}
		f, err := os.OpenFile(absPath, os.O_CREATE|os.O_RDWR, 0600) // #nosec G304 -- resolvePath confines this to the configured filesystem path.
		if err != nil {
			return nil, fmt.Errorf("create SQLite service database: %w", err)
		}
		if err = f.Close(); err != nil {
			return nil, err
		}
	}
	if _, err := os.Stat(absPath); err != nil {
		return nil, fmt.Errorf("SQLite service database unavailable: %w", err)
	}
	service := &SQLiteService{queries: cfg.Queries, initStatements: cfg.Init, timeout: cfg.Timeout, maxRows: cfg.MaxRows}
	if !cfg.ReadOnly {
		service.writeDB, err = openSQLite(absPath, "")
		if err != nil {
			return nil, fmt.Errorf("open SQLite service database: %w", err)
		}
		service.writeDB.SetMaxOpenConns(1)
		if err = service.initialize(); err != nil {
			return nil, errors.Join(err, service.Close())
		}
	}
	service.readDB, err = openSQLite(absPath, url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(5000)"}}.Encode())
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open SQLite service read handle: %w", err), service.Close())
	}
	if !cfg.ReadOnly {
		ctx, cancel := context.WithCancel(context.Background())
		service.cancel = cancel
		service.wg.Add(1)
		go service.cleanupLoop(ctx, cfg.CleanupInterval)
	}
	return service, nil
}

func resolvePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" || strings.HasPrefix(path, "file:") || strings.ContainsAny(path, "?#\x00") {
		return "", fmt.Errorf("invalid SQLite service path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve SQLite service path: %w", err)
	}
	return abs, nil
}

func openSQLite(path, query string) (*sql.DB, error) {
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: query}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	if query == "" {
		for _, pragma := range []string{"PRAGMA journal_mode=WAL", "PRAGMA synchronous=NORMAL", "PRAGMA busy_timeout=5000"} {
			if _, err := db.Exec(pragma); err != nil {
				return nil, errors.Join(err, db.Close())
			}
		}
	}
	return db, nil
}

func (s *SQLiteService) initialize() error {
	if _, err := s.writeDB.Exec(`CREATE TABLE IF NOT EXISTS eb_kv (key TEXT PRIMARY KEY, value BLOB NOT NULL, expires_at INTEGER)`); err != nil {
		return fmt.Errorf("create SQLite service key/value table: %w", err)
	}
	if _, err := s.writeDB.Exec(`CREATE INDEX IF NOT EXISTS eb_kv_expires_at ON eb_kv(expires_at)`); err != nil {
		return fmt.Errorf("create SQLite service expiry index: %w", err)
	}
	if len(s.initStatements) > 0 {
		tx, err := s.writeDB.Begin()
		if err != nil {
			return fmt.Errorf("begin SQLite service init transaction: %w", err)
		}
		for i, statement := range s.initStatements {
			if _, err := tx.Exec(statement); err != nil {
				return errors.Join(fmt.Errorf("execute SQLite service init statement %d: %w", i+1, err), tx.Rollback())
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit SQLite service init transaction: %w", err)
		}
	}
	return nil
}

func validateQueries(queries map[string]QueryConfig) error {
	for name, q := range queries {
		if err := validateQueryNameKindSQL(name, q); err != nil {
			return err
		}
		if err := validateQueryPlaceholders(name, q); err != nil {
			return err
		}
		if err := validateUniqueParams(name, q.Params); err != nil {
			return err
		}
	}
	return nil
}

func validateQueryNameKindSQL(name string, q QueryConfig) error {
	if !sqliteQueryNamePattern.MatchString(name) {
		return fmt.Errorf("invalid query name %q", name)
	}
	if q.Kind != "read" && q.Kind != "write" {
		return fmt.Errorf("query %q has invalid kind %q", name, q.Kind)
	}
	if strings.TrimSpace(q.SQL) == "" {
		return fmt.Errorf("query %q has empty SQL", name)
	}
	if q.Kind == "read" {
		statement := strings.ToUpper(strings.TrimSpace(q.SQL))
		if !strings.HasPrefix(statement, "SELECT") && !strings.HasPrefix(statement, "WITH") && !strings.HasPrefix(statement, "VALUES") {
			return fmt.Errorf("read query %q must start with SELECT, WITH, or VALUES", name)
		}
	}
	withoutNumbered := numberedPlaceholderPattern.ReplaceAllString(q.SQL, "")
	if strings.Contains(withoutNumbered, "?") || namedPlaceholderPattern.MatchString(q.SQL) {
		return fmt.Errorf("query %q must use numbered SQLite placeholders", name)
	}
	return nil
}

func validateQueryPlaceholders(name string, q QueryConfig) error {
	seen, highest := map[int]bool{}, 0
	for _, m := range numberedPlaceholderPattern.FindAllStringSubmatch(q.SQL, -1) {
		var n int
		if _, err := fmt.Sscanf(m[1], "%d", &n); err != nil || n < 1 {
			return fmt.Errorf("query %q has invalid placeholder %q", name, m[0])
		}
		seen[n] = true
		if n > highest {
			highest = n
		}
	}
	if highest != len(q.Params) {
		return fmt.Errorf("query %q uses highest placeholder ?%d but declares %d params", name, highest, len(q.Params))
	}
	for n := 1; n <= highest; n++ {
		if !seen[n] {
			return fmt.Errorf("query %q is missing placeholder ?%d", name, n)
		}
	}
	return nil
}

func validateUniqueParams(name string, params []string) error {
	seen := make(map[string]bool, len(params))
	for _, p := range params {
		if seen[p] {
			return fmt.Errorf("query %q has duplicate parameter %q", name, p)
		}
		seen[p] = true
	}
	return nil
}

func (s *SQLiteService) Get(parent context.Context, key string) ([]byte, bool, error) {
	if key == "" {
		return nil, false, fmt.Errorf("SQLite service key must not be empty")
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	var value []byte
	err := s.readDB.QueryRowContext(ctx, `SELECT value FROM eb_kv WHERE key=?1 AND (expires_at IS NULL OR expires_at>?2)`, key, time.Now().UTC().UnixNano()).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("get SQLite service key: %w", err)
	}
	return value, true, nil
}

func (s *SQLiteService) SupportsOperation(operation string) bool {
	if s.writeDB == nil && (operation == "set" || operation == "delete" || operation == "exec") {
		return false
	}
	return true
}

func (s *SQLiteService) Set(parent context.Context, key string, value []byte, ttl time.Duration) error {
	if s.writeDB == nil {
		return fmt.Errorf("sqlite service is read-only")
	}
	if key == "" {
		return fmt.Errorf("SQLite service key must not be empty")
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	var expires any
	if ttl > 0 {
		now := time.Now().UTC()
		const maxInt64 = int64(1<<63 - 1)
		if ttl > 100*365*24*time.Hour || ttl > time.Duration(maxInt64-now.UnixNano()) {
			return fmt.Errorf("ttl is too large")
		}
		expires = now.Add(ttl).UnixNano()
	}
	_, err := s.writeDB.ExecContext(ctx, `INSERT INTO eb_kv(key,value,expires_at) VALUES(?1,?2,?3) ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at=excluded.expires_at`, key, value, expires)
	if err != nil {
		return fmt.Errorf("set SQLite service key: %w", err)
	}
	return nil
}

func (s *SQLiteService) Delete(parent context.Context, key string) error {
	if s.writeDB == nil {
		return fmt.Errorf("sqlite service is read-only")
	}
	if key == "" {
		return fmt.Errorf("SQLite service key must not be empty")
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	if _, err := s.writeDB.ExecContext(ctx, `DELETE FROM eb_kv WHERE key=?1`, key); err != nil {
		return fmt.Errorf("delete SQLite service key: %w", err)
	}
	return nil
}

func (s *SQLiteService) queryConfig(name string, params map[string]any, kind string) (QueryConfig, []any, error) {
	q, ok := s.queries[name]
	if !ok {
		return QueryConfig{}, nil, fmt.Errorf("unknown SQLite service query %q", name)
	}
	if q.Kind != kind {
		return QueryConfig{}, nil, fmt.Errorf("SQLite service query %q is %s, not %s", name, q.Kind, kind)
	}
	args := make([]any, len(q.Params))
	for i, p := range q.Params {
		v, ok := params[p]
		if !ok {
			return QueryConfig{}, nil, fmt.Errorf("query %q missing parameter %q", name, p)
		}
		args[i] = v
	}
	if len(params) != len(q.Params) {
		return QueryConfig{}, nil, fmt.Errorf("query %q received unexpected parameters", name)
	}
	return q, args, nil
}

func (s *SQLiteService) Query(parent context.Context, name string, params map[string]any) ([]map[string]any, error) {
	q, args, err := s.queryConfig(name, params, "read")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	rows, err := s.readDB.QueryContext(ctx, q.SQL, args...)
	if err != nil {
		return nil, fmt.Errorf("execute SQLite service query %q: %w", name, err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			slog.Default().Debug("SQLite service query rows close failed", "error", err)
		}
	}()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	result := make([]map[string]any, 0)
	for rows.Next() {
		if len(result) >= s.maxRows {
			return nil, fmt.Errorf("query %q exceeded maxRows %d", name, s.maxRows)
		}
		row, err := scanSQLiteRow(rows, cols)
		if err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read SQLite service query %q: %w", name, err)
	}
	return result, nil
}

type rowScanner interface{ Scan(...any) error }

func scanSQLiteRow(rows rowScanner, cols []string) (map[string]any, error) {
	values, dest := make([]any, len(cols)), make([]any, len(cols))
	for i := range values {
		dest[i] = &values[i]
	}
	if err := rows.Scan(dest...); err != nil {
		return nil, fmt.Errorf("scan SQLite service query row: %w", err)
	}
	row := make(map[string]any, len(cols))
	for i, col := range cols {
		if b, ok := values[i].([]byte); ok {
			values[i] = string(b)
		}
		row[col] = values[i]
	}
	return row, nil
}

func (s *SQLiteService) Exec(parent context.Context, name string, params map[string]any) (map[string]any, error) {
	if s.writeDB == nil {
		return nil, fmt.Errorf("sqlite service is read-only")
	}
	q, args, err := s.queryConfig(name, params, "write")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	result, err := s.writeDB.ExecContext(ctx, q.SQL, args...)
	if err != nil {
		return nil, fmt.Errorf("execute SQLite service command %q: %w", name, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	response := map[string]any{"rowsAffected": rows}
	statement := strings.ToUpper(strings.TrimSpace(q.SQL))
	if strings.HasPrefix(statement, "INSERT") || strings.HasPrefix(statement, "REPLACE") {
		id, err := result.LastInsertId()
		if err != nil {
			return nil, err
		}
		response["lastInsertId"] = id
	}
	return response, nil
}

func (s *SQLiteService) cleanupLoop(ctx context.Context, interval time.Duration) {
	defer s.wg.Done()
	defer s.Recover("SQLite cleanup loop")
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.cleanup(ctx)
		}
	}
}
func (s *SQLiteService) cleanup(ctx context.Context) {
	opCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if _, err := s.writeDB.ExecContext(opCtx, `DELETE FROM eb_kv WHERE expires_at IS NOT NULL AND expires_at<=?1`, time.Now().UTC().UnixNano()); err != nil {
		slog.Default().Debug("SQLite service cleanup failed", "error", err)
	}
}

func (s *SQLiteService) Close() error {
	s.closeMu.Lock()
	if s.closed {
		s.closeMu.Unlock()
		return nil
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	s.closeMu.Unlock()
	s.wg.Wait()
	var err error
	if s.readDB != nil {
		err = errors.Join(err, s.readDB.Close())
	}
	if s.writeDB != nil {
		err = errors.Join(err, s.writeDB.Close())
	}
	return err
}

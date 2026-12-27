package dashboard

import (
	"context"
	"crypto/rand"
	"database/sql"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	_ "modernc.org/sqlite"
)

var (
	ErrNotFound     = errors.New("dashboard run not found")
	ErrOutputLimit  = errors.New("dashboard output limit reached")
	ErrStorageLimit = errors.New("dashboard storage limit reached")
)

//go:embed schema.sql
var schemaFS embed.FS

type Run struct {
	ID            string    `json:"id"`
	Pipeline      string    `json:"pipeline"`
	StartedAt     time.Time `json:"startedAt"`
	FinishedAt    time.Time `json:"finishedAt,omitempty"`
	RepositoryURL string    `json:"repositoryUrl,omitempty"`
	Commit        string    `json:"commit,omitempty"`
	Outcome       string    `json:"outcome"`
	Publication   string    `json:"publication"`
	Stages        []Stage   `json:"stages"`
	LogBytes      int64     `json:"logBytes"`
	Truncated     bool      `json:"truncated"`
	CaptureError  string    `json:"captureError,omitempty"`
	Attempts      []Attempt `json:"attempts,omitempty"`
}

type Stage struct {
	Kind  string `json:"kind"`
	Index int    `json:"index,omitempty"`
	Type  string `json:"type"`
}

type Attempt struct {
	RunnerIndex int       `json:"runnerIndex"`
	RunnerType  string    `json:"runnerType"`
	Number      int       `json:"number"`
	StartedAt   time.Time `json:"startedAt"`
	FinishedAt  time.Time `json:"finishedAt,omitempty"`
	DurationMS  int64     `json:"durationMs"`
	Outcome     string    `json:"outcome"`
	Error       string    `json:"error,omitempty"`
}

type LogEvent struct {
	Sequence int64     `json:"sequence"`
	At       time.Time `json:"at"`
	Stream   string    `json:"stream"`
	Data     string    `json:"data"`
	Kind     string    `json:"kind,omitempty"`
}

type LogComponent struct {
	ID          string     `json:"id"`
	Pipeline    string     `json:"pipeline"`
	Type        string     `json:"type"`
	Count       int64      `json:"count"`
	LastRecord  time.Time  `json:"lastRecord"`
	WarnCount   int64      `json:"warnCount"`
	ErrorCount  int64      `json:"errorCount"`
	LastErrorAt *time.Time `json:"lastErrorAt,omitempty"`
}

type RunFilter struct {
	Pipeline    string
	PipelineSet bool
	Outcome     string
	Query       string
	Since       *time.Time
	Until       *time.Time
}

type RunPage struct {
	Runs   []Run `json:"runs"`
	Limit  int   `json:"limit"`
	Offset int   `json:"offset"`
	Total  int64 `json:"total"`
}

type SubscribeResult struct {
	Replay []LogEvent
	Gap    bool
	Events <-chan LogEvent
	Cancel func()
}

type Store struct {
	db              *sql.DB
	path            string
	retention       time.Duration
	maxStorageBytes int64
	maxOutputBytes  int64
	subMu           sync.Mutex
	componentMu     sync.Mutex
	subscribers     map[string]map[chan LogEvent]struct{}
}

func OpenStore(cfg config.DashboardConfig) (*Store, error) {
	retention, err := time.ParseDuration(cfg.Retention)
	if err != nil || retention <= 0 {
		return nil, fmt.Errorf("dashboard retention must be a positive duration")
	}
	if cfg.MaxStorageBytes <= 0 || cfg.MaxOutputBytes <= 0 {
		return nil, fmt.Errorf("dashboard storage and output limits must be positive")
	}
	absPath, err := filepath.Abs(cfg.DatabasePath)
	if err != nil {
		return nil, fmt.Errorf("resolve dashboard database path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return nil, fmt.Errorf("create dashboard database directory: %w", err)
	}
	// #nosec G304 -- this is the explicitly configured local database path.
	file, err := os.OpenFile(absPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create dashboard database file: %w", err)
	}
	if err := file.Close(); err != nil {
		return nil, fmt.Errorf("close dashboard database file: %w", err)
	}
	db, err := sql.Open("sqlite", absPath)
	if err != nil {
		return nil, fmt.Errorf("open dashboard database: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	store := &Store{
		db:              db,
		path:            absPath,
		retention:       retention,
		maxStorageBytes: cfg.MaxStorageBytes,
		maxOutputBytes:  cfg.MaxOutputBytes,
		subscribers:     make(map[string]map[chan LogEvent]struct{}),
	}
	if err := store.initialize(context.Background()); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if _, err := db.Exec("UPDATE runs SET finished_at=?, outcome='interrupted' WHERE finished_at IS NULL", time.Now().UTC().UnixNano()); err != nil {
		return nil, errors.Join(fmt.Errorf("mark interrupted dashboard runs: %w", err), db.Close())
	}
	if err := store.Cleanup(context.Background(), time.Now()); err != nil {
		return nil, errors.Join(fmt.Errorf("clean dashboard history: %w", err), db.Close())
	}
	return store, nil
}

func (s *Store) initialize(ctx context.Context) error {
	for _, statement := range []string{
		"PRAGMA auto_vacuum=INCREMENTAL",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA foreign_keys=ON",
		"PRAGMA busy_timeout=5000",
	} {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("configure dashboard SQLite (%s): %w", statement, err)
		}
	}
	var version int
	if err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return fmt.Errorf("read dashboard schema version: %w", err)
	}
	return s.initializeSchemaVersion(ctx, version)
}

func (s *Store) initializeSchemaVersion(ctx context.Context, version int) error {
	if version > 4 {
		return fmt.Errorf("dashboard schema version %d is newer than supported version 4", version)
	}
	switch version {
	case 0:
		return s.createDashboardSchema(ctx)
	case 1:
		if err := s.migrateDashboardSchemaV1ToV2(ctx); err != nil {
			return err
		}
		version = 2
	case 2:
	case 3:
	case 4:
		return nil
	default:
		return fmt.Errorf("unsupported dashboard schema version %d", version)
	}
	if version == 2 {
		if err := s.migrateDashboardSchemaV2ToV3(ctx); err != nil {
			return err
		}
		version = 3
	}
	if version == 3 {
		return s.migrateDashboardSchemaV3ToV4(ctx)
	}
	return nil
}

func (s *Store) createDashboardSchema(ctx context.Context) error {
	schema, err := schemaFS.ReadFile("schema.sql")
	if err != nil {
		return fmt.Errorf("read dashboard schema: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin dashboard schema transaction: %w", err)
	}
	if _, err := tx.ExecContext(ctx, string(schema)); err != nil {
		return errors.Join(fmt.Errorf("create dashboard schema: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, "PRAGMA user_version=4"); err != nil {
		return errors.Join(fmt.Errorf("set dashboard schema version: %w", err), tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit dashboard schema: %w", err)
	}
	return nil
}

func (s *Store) migrateDashboardSchemaV1ToV2(ctx context.Context) error {
	schema, err := schemaFS.ReadFile("schema.sql")
	if err != nil {
		return fmt.Errorf("read dashboard schema migration: %w", err)
	}
	start := strings.Index(string(schema), "CREATE TABLE component_log_events")
	if start < 0 {
		return fmt.Errorf("dashboard component log schema is missing")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin dashboard schema migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, string(schema[start:])); err != nil {
		return errors.Join(fmt.Errorf("create dashboard component log schema: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, "PRAGMA user_version=2"); err != nil {
		return errors.Join(fmt.Errorf("set dashboard schema version: %w", err), tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit dashboard schema migration: %w", err)
	}
	return nil
}

func (s *Store) migrateDashboardSchemaV2ToV3(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin dashboard stage snapshot migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE runs ADD COLUMN stages_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
		return errors.Join(fmt.Errorf("add dashboard run stages: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, "PRAGMA user_version=3"); err != nil {
		return errors.Join(fmt.Errorf("set dashboard schema version: %w", err), tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit dashboard stage snapshot migration: %w", err)
	}
	return nil
}

func (s *Store) migrateDashboardSchemaV3ToV4(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin dashboard pipeline migration: %w", err)
	}
	for _, table := range []string{"runs", "component_log_events"} {
		hasPipeline, err := tableHasColumn(ctx, tx, table, "pipeline")
		if err != nil {
			return errors.Join(fmt.Errorf("inspect dashboard %s columns: %w", table, err), tx.Rollback())
		}
		if !hasPipeline {
			if _, err := tx.ExecContext(ctx, `ALTER TABLE `+table+` ADD COLUMN pipeline TEXT NOT NULL DEFAULT ''`); err != nil {
				return errors.Join(fmt.Errorf("add dashboard %s pipeline: %w", table, err), tx.Rollback())
			}
		}
	}
	if _, err := tx.ExecContext(ctx, "CREATE INDEX IF NOT EXISTS component_log_events_pipeline_component_id_id ON component_log_events(pipeline, component_id, id)"); err != nil {
		return errors.Join(fmt.Errorf("index dashboard component pipelines: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, "CREATE INDEX IF NOT EXISTS runs_pipeline_started_at_id ON runs(pipeline, started_at DESC, id DESC)"); err != nil {
		return errors.Join(fmt.Errorf("index dashboard run pipelines: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, "PRAGMA user_version=4"); err != nil {
		return errors.Join(fmt.Errorf("set dashboard schema version: %w", err), tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit dashboard pipeline migration: %w", err)
	}
	return nil
}

func tableHasColumn(ctx context.Context, tx *sql.Tx, table, column string) (has bool, retErr error) {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return false, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for rows.Next() {
		var index, notNull, primaryKey int
		var name, dataType string
		var defaultValue sql.NullString
		if err := rows.Scan(&index, &name, &dataType, &notNull, &defaultValue, &primaryKey); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

func NewRunID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate dashboard run id: %w", err)
	}
	value[6] = value[6]&0x0f | 0x40
	value[8] = value[8]&0x3f | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s", hex.EncodeToString(value[0:4]), hex.EncodeToString(value[4:6]), hex.EncodeToString(value[6:8]), hex.EncodeToString(value[8:10]), hex.EncodeToString(value[10:16])), nil
}

func (s *Store) CreateRun(ctx context.Context, run Run) error {
	if run.ID == "" {
		return fmt.Errorf("dashboard run id cannot be empty")
	}
	if run.StartedAt.IsZero() {
		run.StartedAt = time.Now()
	}
	if run.Stages == nil {
		run.Stages = []Stage{}
	}
	stagesJSON, err := json.Marshal(run.Stages)
	if err != nil {
		return fmt.Errorf("encode dashboard run stages: %w", err)
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO runs (id, pipeline, started_at, repository_url, commit_sha, outcome, publication, stages_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		run.ID, run.Pipeline, run.StartedAt.UTC().UnixNano(), run.RepositoryURL, run.Commit, "running", "unknown", string(stagesJSON))
	if err != nil {
		return fmt.Errorf("create dashboard run: %w", err)
	}
	return nil
}

func (s *Store) SaveAttempt(ctx context.Context, runID string, attempt Attempt) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO attempts (run_id, runner_index, runner_type, attempt, started_at, finished_at, duration_ms, outcome, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		runID, attempt.RunnerIndex, attempt.RunnerType, attempt.Number, attempt.StartedAt.UTC().UnixNano(), nullableTime(attempt.FinishedAt), attempt.DurationMS, attempt.Outcome, attempt.Error)
	if err != nil {
		return fmt.Errorf("save dashboard attempt: %w", err)
	}
	return nil
}

func (s *Store) FinishRun(ctx context.Context, runID, outcome, publication, captureError string, at time.Time) error {
	result, err := s.db.ExecContext(ctx, `UPDATE runs SET finished_at=?, outcome=?, publication=?, capture_error=? WHERE id=?`,
		at.UTC().UnixNano(), outcome, publication, captureError, runID)
	if err != nil {
		return fmt.Errorf("finish dashboard run: %w", err)
	}
	if count, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("check finished dashboard run: %w", err)
	} else if count == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) AppendLog(ctx context.Context, runID, stream, data string, at time.Time) (LogEvent, error) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return LogEvent{}, fmt.Errorf("begin dashboard log transaction: %w", err)
	}
	var runBytes, totalBytes int64
	if err := tx.QueryRowContext(ctx, "SELECT log_bytes FROM runs WHERE id=?", runID).Scan(&runBytes); err != nil {
		rollbackErr := tx.Rollback()
		if errors.Is(err, sql.ErrNoRows) {
			return LogEvent{}, errors.Join(ErrNotFound, rollbackErr)
		}
		return LogEvent{}, errors.Join(fmt.Errorf("read dashboard run log size: %w", err), rollbackErr)
	}
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(log_bytes), 0) FROM runs").Scan(&totalBytes); err != nil {
		return LogEvent{}, errors.Join(fmt.Errorf("read dashboard total log size: %w", err), tx.Rollback())
	}
	if int64(len(data)) > s.maxOutputBytes-runBytes {
		rollbackErr := tx.Rollback()
		_, markErr := s.db.ExecContext(ctx, "UPDATE runs SET truncated=1 WHERE id=?", runID)
		return LogEvent{}, errors.Join(ErrOutputLimit, rollbackErr, markErr)
	}
	if int64(len(data)) > s.maxStorageBytes-totalBytes {
		rollbackErr := tx.Rollback()
		if err := s.pruneOldestCompleted(ctx); err != nil {
			return LogEvent{}, errors.Join(ErrStorageLimit, rollbackErr, err)
		}
		return LogEvent{}, errors.Join(ErrStorageLimit, rollbackErr, s.markTruncated(ctx, runID))
	}
	var sequence int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(sequence), 0)+1 FROM log_events WHERE run_id=?", runID).Scan(&sequence); err != nil {
		return LogEvent{}, errors.Join(fmt.Errorf("allocate dashboard log sequence: %w", err), tx.Rollback())
	}
	if at.IsZero() {
		at = time.Now()
	}
	event := LogEvent{Sequence: sequence, At: at.UTC(), Stream: stream, Data: data}
	if _, err := tx.ExecContext(ctx, "INSERT INTO log_events (run_id, sequence, created_at, stream, data) VALUES (?, ?, ?, ?, ?)", runID, sequence, event.At.UnixNano(), stream, data); err != nil {
		return LogEvent{}, errors.Join(fmt.Errorf("persist dashboard log chunk: %w", err), tx.Rollback())
	}
	if _, err := tx.ExecContext(ctx, "UPDATE runs SET log_bytes=log_bytes+? WHERE id=?", len(data), runID); err != nil {
		return LogEvent{}, errors.Join(fmt.Errorf("update dashboard log size: %w", err), tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return LogEvent{}, fmt.Errorf("commit dashboard log chunk: %w", err)
	}
	for subscriber := range s.subscribers[runID] {
		select {
		case subscriber <- event:
		default:
			close(subscriber)
			delete(s.subscribers[runID], subscriber)
		}
	}
	return event, nil
}

func (s *Store) AppendComponentLog(ctx context.Context, componentID, componentType, eventID, data string, at time.Time) (LogEvent, error) {
	return s.AppendPipelineComponentLog(ctx, "", componentID, componentType, eventID, data, at)
}

func (s *Store) AppendPipelineComponentLog(ctx context.Context, pipeline, componentID, componentType, eventID, data string, at time.Time) (LogEvent, error) {
	s.componentMu.Lock()
	defer s.componentMu.Unlock()
	if componentID == "" {
		return LogEvent{}, fmt.Errorf("dashboard component id cannot be empty")
	}
	if at.IsZero() {
		at = time.Now()
	}
	data = Redact(data)
	dataBytes := int64(len(data))
	if dataBytes > s.maxOutputBytes {
		return LogEvent{}, ErrOutputLimit
	}
	s.subMu.Lock()
	defer s.subMu.Unlock()
	var componentBytes, totalBytes int64
	if err := s.db.QueryRowContext(ctx, "SELECT COALESCE(SUM(bytes), 0) FROM component_log_events WHERE pipeline=? AND component_id=?", pipeline, componentID).Scan(&componentBytes); err != nil {
		return LogEvent{}, fmt.Errorf("read component log size: %w", err)
	}
	for componentBytes+dataBytes > s.maxOutputBytes {
		removed, found, err := s.pruneOldestPipelineComponentLog(ctx, pipeline, componentID)
		if err != nil {
			return LogEvent{}, err
		}
		if !found {
			return LogEvent{}, ErrOutputLimit
		}
		componentBytes -= removed
	}
	if err := s.db.QueryRowContext(ctx, "SELECT COALESCE(SUM(log_bytes), 0) + COALESCE((SELECT SUM(bytes) FROM component_log_events), 0) FROM runs").Scan(&totalBytes); err != nil {
		return LogEvent{}, fmt.Errorf("read dashboard total log size: %w", err)
	}
	for totalBytes+dataBytes > s.maxStorageBytes {
		removed, found, err := s.pruneOldestComponentLog(ctx, "")
		if err != nil {
			return LogEvent{}, err
		}
		if found {
			totalBytes -= removed
			continue
		}
		result, err := s.db.ExecContext(ctx, `DELETE FROM runs WHERE id=(SELECT id FROM runs WHERE finished_at IS NOT NULL ORDER BY finished_at ASC LIMIT 1)`)
		if err != nil {
			return LogEvent{}, fmt.Errorf("prune completed run for dashboard storage: %w", err)
		}
		count, err := result.RowsAffected()
		if err != nil {
			return LogEvent{}, fmt.Errorf("check pruned dashboard run: %w", err)
		}
		if count == 0 {
			return LogEvent{}, ErrStorageLimit
		}
		if err := s.db.QueryRowContext(ctx, "SELECT COALESCE(SUM(log_bytes), 0) + COALESCE((SELECT SUM(bytes) FROM component_log_events), 0) FROM runs").Scan(&totalBytes); err != nil {
			return LogEvent{}, fmt.Errorf("read dashboard total log size: %w", err)
		}
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO component_log_events (pipeline, component_id, component_type, event_id, created_at, data, bytes) VALUES (?, ?, ?, ?, ?, ?, ?)`, pipeline, componentID, componentType, eventID, at.UTC().UnixNano(), data, len(data))
	if err != nil {
		return LogEvent{}, fmt.Errorf("persist component log: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return LogEvent{}, fmt.Errorf("read component log id: %w", err)
	}
	return LogEvent{Sequence: id, At: at.UTC(), Stream: slogRecordKind, Data: data}, nil
}

func (s *Store) pruneOldestComponentLog(ctx context.Context, componentID string) (int64, bool, error) {
	return s.pruneOldestPipelineComponentLog(ctx, "", componentID)
}

func (s *Store) pruneOldestPipelineComponentLog(ctx context.Context, pipeline, componentID string) (int64, bool, error) {
	query := `SELECT id, bytes FROM component_log_events ORDER BY created_at ASC, id ASC LIMIT 1`
	args := []any{}
	if componentID != "" {
		query = `SELECT id, bytes FROM component_log_events WHERE pipeline=? AND component_id=? ORDER BY created_at ASC, id ASC LIMIT 1`
		args = append(args, pipeline, componentID)
	}
	var id int64
	var bytes int64
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&id, &bytes); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("select oldest dashboard component log: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM component_log_events WHERE id=?`, id); err != nil {
		return 0, false, fmt.Errorf("prune oldest dashboard component log: %w", err)
	}
	return bytes, true, nil
}

func (s *Store) BindComponentEventLogs(ctx context.Context, componentID, eventID, runID string) error {
	if componentID == "" || eventID == "" || runID == "" {
		return nil
	}
	s.componentMu.Lock()
	defer s.componentMu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT id, created_at, data FROM component_log_events WHERE component_id=? AND event_id=? ORDER BY id`, componentID, eventID)
	if err != nil {
		return fmt.Errorf("read source event logs: %w", err)
	}
	var events []LogEvent
	for rows.Next() {
		var event LogEvent
		var created int64
		if err := rows.Scan(&event.Sequence, &created, &event.Data); err != nil {
			return errors.Join(fmt.Errorf("scan source event log: %w", err), rows.Close())
		}
		event.At = time.Unix(0, created).UTC()
		event.Stream = "slog:" + componentID
		event.Data = bindSlogRecord(event.Data, runID, componentID)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return errors.Join(fmt.Errorf("read source event logs: %w", err), rows.Close())
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close source event logs: %w", err)
	}
	for _, event := range events {
		if _, err := s.AppendLog(ctx, runID, event.Stream, event.Data, event.At); err != nil {
			return err
		}
	}
	if len(events) > 0 {
		if _, err := s.db.ExecContext(ctx, `DELETE FROM component_log_events WHERE component_id=? AND event_id=?`, componentID, eventID); err != nil {
			return fmt.Errorf("remove bound component logs: %w", err)
		}
	}
	return nil
}

func (s *Store) ListLogComponents(ctx context.Context) ([]LogComponent, error) {
	return s.ListLogComponentsByPipeline(ctx, nil)
}

func (s *Store) ListLogComponentsFiltered(ctx context.Context, pipeline string) (components []LogComponent, returnErr error) {
	return s.ListLogComponentsByPipeline(ctx, &pipeline)
}

func (s *Store) ListLogComponentsByPipeline(ctx context.Context, pipeline *string) (components []LogComponent, returnErr error) {
	query := `SELECT pipeline, component_id, component_type, COUNT(*), MAX(created_at), SUM(CASE WHEN json_valid(data) AND lower(json_extract(data, '$.level')) IN ('warn', 'warning') THEN 1 ELSE 0 END), SUM(CASE WHEN json_valid(data) AND lower(json_extract(data, '$.level'))='error' THEN 1 ELSE 0 END), MAX(CASE WHEN json_valid(data) AND lower(json_extract(data, '$.level'))='error' THEN created_at END) FROM component_log_events`
	var args []any
	if pipeline != nil {
		query += ` WHERE pipeline=?`
		args = append(args, *pipeline)
	}
	query += ` GROUP BY pipeline, component_id, component_type ORDER BY component_type, pipeline, component_id`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dashboard log components: %w", err)
	}
	defer func() { returnErr = errors.Join(returnErr, rows.Close()) }()
	for rows.Next() {
		var component LogComponent
		var last int64
		var lastError sql.NullInt64
		if err := rows.Scan(&component.Pipeline, &component.ID, &component.Type, &component.Count, &last, &component.WarnCount, &component.ErrorCount, &lastError); err != nil {
			return nil, fmt.Errorf("scan dashboard log component: %w", err)
		}
		component.LastRecord = time.Unix(0, last).UTC()
		if lastError.Valid {
			lastErrorAt := time.Unix(0, lastError.Int64).UTC()
			component.LastErrorAt = &lastErrorAt
		}
		components = append(components, component)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read dashboard log components: %w", err)
	}
	return components, nil
}

func (s *Store) ListComponentLogs(ctx context.Context, componentID string, after int64, limit int) (events []LogEvent, returnErr error) {
	return s.listComponentLogs(ctx, componentID, after, 0, limit, false)
}

func (s *Store) ListComponentLogsBefore(ctx context.Context, componentID string, before int64, limit int) (events []LogEvent, returnErr error) {
	return s.listComponentLogs(ctx, componentID, 0, before, limit, true)
}

func (s *Store) listComponentLogs(ctx context.Context, componentID string, after, before int64, limit int, useBefore bool) (events []LogEvent, returnErr error) {
	events = make([]LogEvent, 0)
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	query := `SELECT id, created_at, data FROM component_log_events WHERE component_id=? AND id>? ORDER BY id LIMIT ?`
	args := []any{componentID, after, limit}
	if useBefore {
		query = `SELECT id, created_at, data FROM component_log_events WHERE component_id=? AND id<? ORDER BY id DESC LIMIT ?`
		args = []any{componentID, before, limit}
	} else if after == 0 {
		query = `SELECT id, created_at, data FROM component_log_events WHERE component_id=? ORDER BY id DESC LIMIT ?`
		args = []any{componentID, limit}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dashboard component logs: %w", err)
	}
	defer func() { returnErr = errors.Join(returnErr, rows.Close()) }()
	for rows.Next() {
		var event LogEvent
		var created int64
		if err := rows.Scan(&event.Sequence, &created, &event.Data); err != nil {
			return nil, fmt.Errorf("scan dashboard component log: %w", err)
		}
		event.At = time.Unix(0, created).UTC()
		event.Stream = slogRecordKind
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read dashboard component logs: %w", err)
	}
	if after == 0 || useBefore {
		for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
			events[i], events[j] = events[j], events[i]
		}
	}
	return events, nil
}

func (s *Store) Subscribe(ctx context.Context, runID string, afterSequence int64) (SubscribeResult, error) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	var exists int
	if err := s.db.QueryRowContext(ctx, "SELECT 1 FROM runs WHERE id=?", runID).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return SubscribeResult{}, ErrNotFound
		}
		return SubscribeResult{}, fmt.Errorf("read dashboard run: %w", err)
	}
	var minimum sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT MIN(sequence) FROM log_events WHERE run_id=?", runID).Scan(&minimum); err != nil {
		return SubscribeResult{}, fmt.Errorf("read earliest dashboard log sequence: %w", err)
	}
	gap := minimum.Valid && afterSequence < minimum.Int64-1
	if gap {
		afterSequence = minimum.Int64 - 1
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence, created_at, stream, data FROM log_events WHERE run_id=? AND sequence>? ORDER BY sequence LIMIT 1000`, runID, afterSequence)
	if err != nil {
		return SubscribeResult{}, fmt.Errorf("read dashboard log replay: %w", err)
	}
	var replay []LogEvent
	for rows.Next() {
		var event LogEvent
		var created int64
		if err := rows.Scan(&event.Sequence, &created, &event.Stream, &event.Data); err != nil {
			return SubscribeResult{}, errors.Join(fmt.Errorf("scan dashboard log replay: %w", err), rows.Close())
		}
		event.At = time.Unix(0, created).UTC()
		replay = append(replay, event)
	}
	if err := rows.Err(); err != nil {
		return SubscribeResult{}, errors.Join(fmt.Errorf("read dashboard log replay: %w", err), rows.Close())
	}
	if err := rows.Close(); err != nil {
		return SubscribeResult{}, fmt.Errorf("close dashboard replay rows: %w", err)
	}
	channel := make(chan LogEvent, 128)
	if s.subscribers[runID] == nil {
		s.subscribers[runID] = make(map[chan LogEvent]struct{})
	}
	s.subscribers[runID][channel] = struct{}{}
	var once sync.Once
	return SubscribeResult{
		Replay: replay,
		Gap:    gap,
		Events: channel,
		Cancel: func() {
			once.Do(func() {
				s.subMu.Lock()
				defer s.subMu.Unlock()
				if _, ok := s.subscribers[runID][channel]; ok {
					delete(s.subscribers[runID], channel)
					close(channel)
				}
			})
		},
	}, nil
}

func (s *Store) ListRuns(ctx context.Context, limit, offset int) (page RunPage, retErr error) {
	return s.ListRunsFiltered(ctx, limit, offset, RunFilter{})
}

func (s *Store) ListRunsFiltered(ctx context.Context, limit, offset int, filter RunFilter) (page RunPage, retErr error) {
	if limit < 1 {
		limit = 25
	}
	if limit > 100 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	where, args := runFilterSQL(filter)
	var total int64
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM runs"+where, args...).Scan(&total); err != nil {
		return RunPage{}, fmt.Errorf("count dashboard runs: %w", err)
	}
	queryArgs := append(append([]any{}, args...), limit, offset)
	rows, err := s.db.QueryContext(ctx, `SELECT id, pipeline, started_at, finished_at, repository_url, commit_sha, outcome, publication, log_bytes, truncated, capture_error, stages_json FROM runs`+where+` ORDER BY started_at DESC, id DESC LIMIT ? OFFSET ?`, queryArgs...) //nolint:gosec // where is built from constant fragments; user input is bound via args
	if err != nil {
		return RunPage{}, fmt.Errorf("list dashboard runs: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	runs := make([]Run, 0, limit)
	for rows.Next() {
		run, err := scanRun(rows)
		if err != nil {
			return RunPage{}, fmt.Errorf("scan dashboard run: %w", err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return RunPage{}, fmt.Errorf("list dashboard runs: %w", err)
	}
	return RunPage{Runs: runs, Limit: limit, Offset: offset, Total: total}, nil
}

func runFilterSQL(filter RunFilter) (string, []any) {
	conditions := make([]string, 0, 5)
	args := make([]any, 0, 5)
	if filter.PipelineSet || filter.Pipeline != "" {
		conditions = append(conditions, "pipeline=?")
		args = append(args, filter.Pipeline)
	}
	if filter.Outcome != "" {
		conditions = append(conditions, "outcome=?")
		args = append(args, filter.Outcome)
	}
	if filter.Query != "" {
		escaped := strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(filter.Query)
		conditions = append(conditions, "(lower(repository_url) LIKE lower(?) ESCAPE '!' OR lower(commit_sha) LIKE lower(?) ESCAPE '!')")
		args = append(args, "%"+escaped+"%", "%"+escaped+"%")
	}
	if filter.Since != nil {
		conditions = append(conditions, "started_at>=?")
		args = append(args, filter.Since.UTC().UnixNano())
	}
	if filter.Until != nil {
		conditions = append(conditions, "started_at<?")
		args = append(args, filter.Until.UTC().UnixNano())
	}
	if len(conditions) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(conditions, " AND "), args
}

func (s *Store) GetRun(ctx context.Context, id string) (runResult Run, retErr error) {
	run, err := scanRun(s.db.QueryRowContext(ctx, `SELECT id, pipeline, started_at, finished_at, repository_url, commit_sha, outcome, publication, log_bytes, truncated, capture_error, stages_json FROM runs WHERE id=?`, id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Run{}, ErrNotFound
		}
		return Run{}, fmt.Errorf("read dashboard run: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT runner_index, runner_type, attempt, started_at, finished_at, duration_ms, outcome, error FROM attempts WHERE run_id=? ORDER BY runner_index, attempt`, id)
	if err != nil {
		return Run{}, fmt.Errorf("read dashboard run attempts: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for rows.Next() {
		var attempt Attempt
		var started int64
		var finished sql.NullInt64
		if err := rows.Scan(&attempt.RunnerIndex, &attempt.RunnerType, &attempt.Number, &started, &finished, &attempt.DurationMS, &attempt.Outcome, &attempt.Error); err != nil {
			return Run{}, fmt.Errorf("scan dashboard run attempt: %w", err)
		}
		attempt.StartedAt = time.Unix(0, started).UTC()
		if finished.Valid {
			attempt.FinishedAt = time.Unix(0, finished.Int64).UTC()
		}
		run.Attempts = append(run.Attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		return Run{}, fmt.Errorf("read dashboard run attempts: %w", err)
	}
	return run, nil
}

func (s *Store) Cleanup(ctx context.Context, now time.Time) error {
	cutoff := now.Add(-s.retention).UTC().UnixNano()
	if _, err := s.db.ExecContext(ctx, "DELETE FROM runs WHERE finished_at IS NOT NULL AND finished_at<?", cutoff); err != nil {
		return fmt.Errorf("prune expired dashboard runs: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, "DELETE FROM component_log_events WHERE created_at<?", cutoff); err != nil {
		return fmt.Errorf("prune expired dashboard component logs: %w", err)
	}
	return s.pruneToBudget(ctx)
}

func (s *Store) pruneToBudget(ctx context.Context) error {
	for {
		bytes, err := s.diskBytes()
		if err != nil {
			return err
		}
		if bytes <= s.maxStorageBytes {
			return nil
		}
		if err := s.pruneOldestCompleted(ctx); err != nil {
			return err
		}
		if _, err := s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			return fmt.Errorf("checkpoint dashboard database: %w", err)
		}
		if _, err := s.db.ExecContext(ctx, "PRAGMA incremental_vacuum(0)"); err != nil {
			return fmt.Errorf("vacuum dashboard database: %w", err)
		}
		bytes, err = s.diskBytes()
		if err != nil {
			return err
		}
		if bytes <= s.maxStorageBytes {
			return nil
		}
		var remaining int
		if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM runs WHERE finished_at IS NOT NULL").Scan(&remaining); err != nil {
			return fmt.Errorf("count prunable dashboard runs: %w", err)
		}
		if remaining == 0 {
			return nil
		}
	}
}

func (s *Store) pruneOldestCompleted(ctx context.Context) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM runs WHERE id=(SELECT id FROM runs WHERE finished_at IS NOT NULL ORDER BY finished_at ASC LIMIT 1)`)
	if err != nil {
		return fmt.Errorf("prune oldest completed dashboard run: %w", err)
	}
	if count, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("check pruned dashboard run: %w", err)
	} else if count == 0 {
		if _, err := s.db.ExecContext(ctx, `DELETE FROM component_log_events WHERE id=(SELECT id FROM component_log_events ORDER BY created_at ASC, id ASC LIMIT 1)`); err != nil {
			return fmt.Errorf("prune oldest dashboard component log: %w", err)
		}
	}
	return nil
}

func (s *Store) diskBytes() (int64, error) {
	var total int64
	for _, path := range []string{s.path, s.path + "-wal", s.path + "-shm"} {
		info, err := os.Stat(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return 0, fmt.Errorf("stat dashboard database: %w", err)
		}
		total += info.Size()
	}
	return total, nil
}

func (s *Store) markTruncated(ctx context.Context, runID string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE runs SET truncated=1 WHERE id=?", runID)
	return err
}

func (s *Store) Close() error {
	s.subMu.Lock()
	for runID, subscribers := range s.subscribers {
		for subscriber := range subscribers {
			close(subscriber)
			delete(subscribers, subscriber)
		}
		delete(s.subscribers, runID)
	}
	s.subMu.Unlock()
	if _, err := s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		return errors.Join(fmt.Errorf("checkpoint dashboard database during close: %w", err), s.db.Close())
	}
	return s.db.Close()
}

func scanRun(scanner interface{ Scan(...any) error }) (Run, error) {
	var run Run
	var started int64
	var finished sql.NullInt64
	var truncated int
	var stagesJSON string
	if err := scanner.Scan(&run.ID, &run.Pipeline, &started, &finished, &run.RepositoryURL, &run.Commit, &run.Outcome, &run.Publication, &run.LogBytes, &truncated, &run.CaptureError, &stagesJSON); err != nil {
		return Run{}, err
	}
	if err := json.Unmarshal([]byte(stagesJSON), &run.Stages); err != nil {
		return Run{}, fmt.Errorf("decode dashboard run stages: %w", err)
	}
	if run.Stages == nil {
		run.Stages = []Stage{}
	}
	run.StartedAt = time.Unix(0, started).UTC()
	if finished.Valid {
		run.FinishedAt = time.Unix(0, finished.Int64).UTC()
	}
	run.Truncated = truncated != 0
	return run, nil
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC().UnixNano()
}

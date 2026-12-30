package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	dbstore "github.com/sandrolain/events-bridge/src/connectors/pgsql/connect"
	"github.com/sandrolain/events-bridge/src/message"
)

// RunnerConfig defines the configuration for PostgreSQL runner connector
type RunnerConfig struct {
	// Database connection string
	// Format: postgres://user:password@host:port/database?sslmode=disable
	// For security, use environment variables or secret managers for credentials
	ConnString string `mapstructure:"connString" validate:"required"`

	// Target table name for inserting records
	// Must be a valid PostgreSQL identifier (alphanumeric + underscore)
	Table string `mapstructure:"table" validate:"required"`

	// Additional column name for metadata or other data
	OtherColumn string `mapstructure:"otherColumn"`

	// Table schema definition (columns)
	// Used for table creation and automigrate
	// Example: [{"name": "id", "type": "SERIAL PRIMARY KEY"}, {"name": "data", "type": "JSONB"}]
	Columns []dbstore.ColumnDefinition `mapstructure:"columns"`

	// Enable automatic table migration
	// If true, creates table if missing and adds/modifies columns to match Columns definition
	AutoMigrate bool `mapstructure:"autoMigrate" default:"false"`

	// Conflict resolution strategy: DO NOTHING, DO UPDATE
	OnConflict dbstore.InsertRecordOnConflict `mapstructure:"onConflict" default:"DO NOTHING"`

	// Constraint name for conflict resolution (e.g., unique constraint)
	ConflictConstraint string `mapstructure:"conflictConstraint"`

	// Columns to check for conflicts (comma-separated)
	ConflictColumns string `mapstructure:"conflictColumns"`

	// Timeout limits the insertion of one event
	Timeout time.Duration `mapstructure:"timeout" default:"5s" validate:"gt=0"`

	// TLS configuration for encrypted connections
	TLS *tlsconfig.Config `mapstructure:"tls"`

	// Maximum number of connections in the pool
	MaxConns int32 `mapstructure:"maxConns" default:"10" validate:"omitempty,min=1,max=100"`

	// Minimum number of connections in the pool
	MinConns int32 `mapstructure:"minConns" default:"2" validate:"omitempty,min=0,max=10"`

	// Enable strict identifier validation (recommended: true)
	StrictValidation bool `mapstructure:"strictValidation" default:"true"`
}

func NewRunnerConfig() any {
	return new(RunnerConfig)
}

type PGSQLRunner struct {
	cfg  *RunnerConfig
	slog *slog.Logger
	pool *pgxpool.Pool
}

// buildPoolConfig creates pgxpool configuration with TLS and connection limits
func (t *PGSQLRunner) buildPoolConfig() (*pgxpool.Config, error) {
	config, err := parsePoolConfig(t.cfg.ConnString)
	if err != nil {
		// The parser error can quote the string, which may hold a resolved secret.
		return nil, errors.New("failed to parse connection string")
	}

	// Apply TLS configuration
	tlsConf, err := tlsconfig.BuildClientConfigIfEnabled(t.cfg.TLS)
	if err != nil {
		return nil, err
	}

	if tlsConf != nil {
		config.ConnConfig.TLSConfig = tlsConf
	}

	// Apply connection pool limits
	config.MaxConns = t.cfg.MaxConns
	config.MinConns = t.cfg.MinConns

	return config, nil
}

// NewRunner creates a PGSQL target from config.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	connString, err := resolveConnString(cfg.ConnString)
	if err != nil {
		return nil, err
	}
	cfg.ConnString = connString

	// Validate table name to prevent SQL injection
	if err := validateIdentifier(cfg.Table, cfg.StrictValidation); err != nil {
		return nil, fmt.Errorf("invalid table name: %w", err)
	}

	// Validate other column if provided
	if cfg.OtherColumn != "" {
		if err := validateIdentifier(cfg.OtherColumn, cfg.StrictValidation); err != nil {
			return nil, fmt.Errorf("invalid other column name: %w", err)
		}
	}

	target := &PGSQLRunner{
		cfg:  cfg,
		slog: slog.Default().With("context", "PGSQL Target"),
	}

	// Build pool configuration with TLS
	poolConfig, err := target.buildPoolConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build pool config: %w", err)
	}

	ctx := context.Background()
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %w", err)
	}

	// Test connection
	pingCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	target.pool = pool

	// Ensure table exists and apply migrations if needed
	if len(cfg.Columns) > 0 {
		ensureArgs := dbstore.EnsureTableArgs{
			TableName:   cfg.Table,
			Columns:     cfg.Columns,
			AutoMigrate: cfg.AutoMigrate,
		}
		if err := dbstore.EnsureTable(ctx, pool, ensureArgs); err != nil {
			pool.Close()
			return nil, fmt.Errorf("failed to ensure table: %w", err)
		}
		target.slog.Info("table ensured",
			"table", cfg.Table,
			"autoMigrate", cfg.AutoMigrate,
			"columns", len(cfg.Columns),
		)
	}

	tlsEnabled := cfg.TLS != nil && cfg.TLS.Enabled
	target.slog.Info("PGSQL target connected",
		"table", cfg.Table,
		"tls", tlsEnabled,
		"strictValidation", cfg.StrictValidation,
	)

	return target, nil
}

func (t *PGSQLRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	record, err := pgsqlRecord(msg)
	if err != nil {
		return err
	}

	logger.Debug("inserting record", "table", t.cfg.Table, "fields", len(record))

	// Use InsertRecord to insert the record
	args := dbstore.InsertRecordArgs{
		TableName:          t.cfg.Table,
		OtherColumn:        t.cfg.OtherColumn,
		BatchRecords:       []dbstore.Record{record},
		OnConflict:         t.cfg.OnConflict,
		ConflictConstraint: t.cfg.ConflictConstraint,
		ConflictColumns:    t.cfg.ConflictColumns,
	}

	if t.cfg.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.cfg.Timeout)
		defer cancel()
	}
	if err := dbstore.InsertRecord(ctx, t.pool, args); err != nil {
		return fmt.Errorf("failed to insert record: %w", err)
	}

	logger.Debug("record inserted successfully", "table", t.cfg.Table)
	return nil
}

// pgsqlRecord builds the row for an event: the JSON data, plus the event metadata for keys the
// data does not set. Credential metadata is left out.
func pgsqlRecord(msg *message.RunnerInput) (dbstore.Record, error) {
	data, err := msg.GetData()
	if err != nil {
		return nil, fmt.Errorf("failed to get message data: %w", err)
	}

	// Parse data as JSON to create a record
	var record dbstore.Record
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, fmt.Errorf("failed to unmarshal message data: %w", err)
	}
	if record == nil {
		return nil, errors.New("message data must be a JSON object, not null")
	}

	// Add metadata as additional fields if needed, without credential metadata
	metadata, err := message.MetadataWithoutCredentials(msg)
	if err != nil {
		return nil, fmt.Errorf("failed to get message metadata: %w", err)
	}

	// Optionally include metadata in the record
	for k, v := range metadata {
		if _, exists := record[k]; !exists {
			record[k] = v
		}
	}
	return record, nil
}

func (t *PGSQLRunner) Close() error {
	if t.pool != nil {
		t.pool.Close()
	}
	return nil
}

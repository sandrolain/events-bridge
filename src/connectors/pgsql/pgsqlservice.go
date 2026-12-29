package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
)

type QueryConfig struct {
	SQL    string   `mapstructure:"sql" validate:"required"`
	Params []string `mapstructure:"params"`
}

type ServiceConfig struct {
	ConnString string                 `mapstructure:"connString" validate:"required"`
	Queries    map[string]QueryConfig `mapstructure:"queries"`
	TLS        *tlsconfig.Config      `mapstructure:"tls"`
	MaxConns   int32                  `mapstructure:"maxConns" default:"10" validate:"omitempty,min=1,max=100"`
	MinConns   int32                  `mapstructure:"minConns" default:"2" validate:"omitempty,min=0,max=10"`
	Timeout    time.Duration          `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	MaxRows    int                    `mapstructure:"maxRows" default:"1000" validate:"omitempty,min=1"`
}

var _ connectors.Service = (*PGSQLService)(nil)
var _ connectors.QueryExecutor = (*PGSQLService)(nil)

type queryRows interface {
	Next() bool
	Values() ([]any, error)
	FieldDescriptions() []pgconn.FieldDescription
	Err() error
	Close()
}

type queryer interface {
	Query(context.Context, string, ...any) (queryRows, error)
}

type poolQueryer struct{ pool *pgxpool.Pool }

func (p poolQueryer) Query(ctx context.Context, sql string, args ...any) (queryRows, error) {
	return p.pool.Query(ctx, sql, args...)
}

type PGSQLService struct {
	pool    *pgxpool.Pool
	queryer queryer
	queries map[string]QueryConfig
	timeout time.Duration
	maxRows int
}

func NewServiceConfig() any { return new(ServiceConfig) }

// parsePoolConfig limits each connection attempt, unless the connection string sets connect_timeout.
// Without a limit, a server that accepts the connection and never answers blocks the connector.
func parsePoolConfig(connString string) (*pgxpool.Config, error) {
	config, err := pgxpool.ParseConfig(connString)
	if err == nil && config.ConnConfig.ConnectTimeout == 0 {
		config.ConnConfig.ConnectTimeout = attemptTimeout
	}
	return config, err
}

func NewService(anyCfg any) (connectors.Service, error) {
	cfg, ok := anyCfg.(*ServiceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateQueries(cfg.Queries); err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL service queries: %w", err)
	}
	connString, err := secrets.Resolve(cfg.ConnString)
	if err != nil {
		return nil, fmt.Errorf("resolve PostgreSQL service connection string: %w", err)
	}
	config, err := parsePoolConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("parse PostgreSQL service connection string: %w", err)
	}
	tlsConf, err := tlsconfig.BuildClientConfigIfEnabled(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("build PostgreSQL service TLS config: %w", err)
	}
	if tlsConf != nil {
		applyServiceTLS(config, tlsConf)
	}
	config.MaxConns, config.MinConns = cfg.MaxConns, cfg.MinConns
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL service pool: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping PostgreSQL service: %w", err)
	}
	return &PGSQLService{pool: pool, queryer: poolQueryer{pool}, queries: cfg.Queries, timeout: cfg.Timeout, maxRows: cfg.MaxRows}, nil
}

func applyServiceTLS(config *pgxpool.Config, tlsConf *tls.Config) {
	if tlsConf == nil {
		return
	}
	config.ConnConfig.TLSConfig = tlsConf
	config.ConnConfig.Fallbacks = nil
}

var queryNamePattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)
var placeholderPattern = regexp.MustCompile(`\$([0-9]+)`)

func validateQueries(queries map[string]QueryConfig) error {
	for name, query := range queries {
		if !queryNamePattern.MatchString(name) {
			return fmt.Errorf("invalid query name %q", name)
		}
		if strings.TrimSpace(query.SQL) == "" {
			return fmt.Errorf("query %q has empty SQL", name)
		}
		params := make(map[string]bool, len(query.Params))
		for _, param := range query.Params {
			if params[param] {
				return fmt.Errorf("query %q has duplicate parameter %q", name, param)
			}
			params[param] = true
		}
		seen, highest := map[int]bool{}, 0
		for _, match := range placeholderPattern.FindAllStringSubmatch(query.SQL, -1) {
			var n int
			if _, err := fmt.Sscanf(match[1], "%d", &n); err != nil || n < 1 {
				return fmt.Errorf("query %q has invalid placeholder %q", name, match[0])
			}
			seen[n] = true
			if n > highest {
				highest = n
			}
		}
		if highest != len(query.Params) {
			return fmt.Errorf("query %q uses highest placeholder $%d but declares %d params", name, highest, len(query.Params))
		}
		for n := 1; n <= highest; n++ {
			if !seen[n] {
				return fmt.Errorf("query %q is missing placeholder $%d", name, n)
			}
		}
	}
	return nil
}

func (s *PGSQLService) Query(parent context.Context, name string, params map[string]any) ([]map[string]any, error) {
	query, ok := s.queries[name]
	if !ok {
		return nil, fmt.Errorf("unknown PostgreSQL service query %q", name)
	}
	args := make([]any, len(query.Params))
	for i, param := range query.Params {
		value, exists := params[param]
		if !exists {
			return nil, fmt.Errorf("query %q missing parameter %q", name, param)
		}
		args[i] = value
	}
	if len(params) != len(query.Params) {
		return nil, fmt.Errorf("query %q received unexpected parameters", name)
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	rows, err := s.queryer.Query(ctx, query.SQL, args...)
	if err != nil {
		return nil, fmt.Errorf("execute PostgreSQL service query %q: %w", name, err)
	}
	defer rows.Close()
	result := make([]map[string]any, 0)
	fields := rows.FieldDescriptions()
	for rows.Next() {
		if len(result) >= s.maxRows {
			return nil, fmt.Errorf("query %q exceeded maxRows %d", name, s.maxRows)
		}
		values, err := rows.Values()
		if err != nil {
			return nil, fmt.Errorf("read PostgreSQL service query %q: %w", name, err)
		}
		row := make(map[string]any, len(fields))
		for i, field := range fields {
			value := values[i]
			if b, ok := value.([]byte); ok {
				value = string(b)
			}
			row[string(field.Name)] = value
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read PostgreSQL service query %q: %w", name, err)
	}
	return result, nil
}

func (s *PGSQLService) Close() error {
	if s.pool != nil {
		s.pool.Close()
	}
	return nil
}

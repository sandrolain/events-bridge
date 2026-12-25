package connectors

import (
	"context"
	"time"
)

const NewServiceMethodName = "NewService"
const NewServiceConfigName = "NewServiceConfig"

// Service is a configured capability provider shared by authorized runners.
type Service interface {
	Close() error
}

// ScopedConfig receives a runtime-only scope before its connector is constructed.
type ScopedConfig interface {
	SetScope(string)
}

// KeyValueReader provides read-only key lookups.
type KeyValueReader interface {
	Get(context.Context, string) ([]byte, bool, error)
}

// KeyValueWriter provides key-value mutations.
type KeyValueWriter interface {
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
}

// QueryExecutor executes a configured named query.
type QueryExecutor interface {
	Query(ctx context.Context, name string, params map[string]any) ([]map[string]any, error)
}

// CommandExecutor executes a configured named write command and returns a provider-neutral result, such as counts or ids.
type CommandExecutor interface {
	Exec(ctx context.Context, name string, params map[string]any) (map[string]any, error)
}

// OperationSupporter optionally rejects granted operations that are unavailable in the configured service mode.
type OperationSupporter interface {
	SupportsOperation(operation string) bool
}

// NewServiceMethodFunc is the constructor signature exported by service plugins.
type NewServiceMethodFunc = func(any) (Service, error)

type ServiceConfig struct {
	Name    string         `yaml:"name" json:"name" mapstructure:"name" validate:"required"`
	Type    string         `yaml:"type" json:"type" mapstructure:"type" validate:"required"`
	Options map[string]any `yaml:"options" json:"options" mapstructure:"options"`
}

type RunnerServiceGrant struct {
	Ref        string   `yaml:"ref" json:"ref" mapstructure:"ref" validate:"required"`
	Operations []string `yaml:"operations" json:"operations" mapstructure:"operations" validate:"required,min=1,dive,oneof=get set delete query exec"`
}

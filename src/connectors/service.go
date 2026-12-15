package connectors

import "context"

const NewServiceMethodName = "NewService"
const NewServiceConfigName = "NewServiceConfig"

// Service is a configured capability provider shared by authorized runners.
type Service interface {
	Close() error
}

// KeyValueReader provides read-only key lookups.
type KeyValueReader interface {
	Get(context.Context, string) ([]byte, bool, error)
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
	Operations []string `yaml:"operations" json:"operations" mapstructure:"operations" validate:"required,min=1,dive,oneof=get"`
}

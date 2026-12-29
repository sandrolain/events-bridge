package main

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/functionmanager"
)

// RunnerConfig holds the whole configuration of one function: how it is called, built and run.
type RunnerConfig struct {
	Name             string                       `mapstructure:"name" validate:"required"`
	Source           connectors.BuildSourceConfig `mapstructure:"source" validate:"required"`
	Dockerfile       string                       `mapstructure:"dockerfile" default:"Dockerfile"`
	PollInterval     time.Duration                `mapstructure:"pollInterval" default:"1m" validate:"gt=0"`
	BuildTimeout     time.Duration                `mapstructure:"buildTimeout" default:"10m" validate:"gt=0"`
	ReadyTimeout     time.Duration                `mapstructure:"readyTimeout" default:"30s" validate:"gt=0"`
	Timeout          time.Duration                `mapstructure:"timeout" default:"30s" validate:"gt=0"`
	MaxResponseBytes int64                        `mapstructure:"maxResponseBytes" default:"10485760" validate:"gt=0"`
	Env              map[string]string            `mapstructure:"env"`
	ForwardMetadata  []string                     `mapstructure:"forwardMetadata"`
	Network          string                       `mapstructure:"network"`
	Memory           string                       `mapstructure:"memory" default:"256m"`
	CPUs             string                       `mapstructure:"cpus" default:"1"`
	PidsLimit        int                          `mapstructure:"pidsLimit" default:"128" validate:"gt=0"`
	Owner            string                       `mapstructure:"owner" default:"events-bridge"`
	SocketVolume     string                       `mapstructure:"socketVolume" default:"events-bridge-functions"`
	SocketDir        string                       `mapstructure:"socketDir" default:"/run/events-bridge/functions"`
}

// NestedPlugins exposes the build source to configuration validation.
func (cfg *RunnerConfig) NestedPlugins() []connectors.NestedPlugin {
	source := cfg.Source
	// An invalid name or directory is reported by ValidateDecodedOptions.
	if completed, err := cfg.completedSource(); err == nil {
		source = completed
	}
	return []connectors.NestedPlugin{{
		Name: "source", Type: source.Type, Options: source.Options,
		Method: connectors.NewBuildSourceMethodName, ConfigMethod: connectors.NewBuildSourceConfigName,
	}}
}

// completedSource adds the options that the manager chooses to the source of the function.
func (cfg *RunnerConfig) completedSource() (connectors.BuildSourceConfig, error) {
	return functionmanager.SourceConfig(cfg.Source, functionmanager.DataDir(cfg.SocketDir), cfg.Name)
}

// function returns what the manager builds and runs, with env as its environment.
func (cfg *RunnerConfig) function(env map[string]string) functionmanager.Function {
	return functionmanager.Function{
		Owner: cfg.Owner, Name: cfg.Name, Dockerfile: cfg.Dockerfile, Env: env,
		Network: cfg.Network, Memory: cfg.Memory, CPUs: cfg.CPUs, PidsLimit: cfg.PidsLimit,
		Volume: cfg.SocketVolume, SocketDir: cfg.SocketDir,
		BuildTimeout: cfg.BuildTimeout, ReadyTimeout: cfg.ReadyTimeout,
	}
}

// ValidateDecodedOptions checks the options during configuration validation, before any runner starts.
func (cfg *RunnerConfig) ValidateDecodedOptions(map[string]any) error {
	if _, err := externalManager(); err != nil {
		return err
	}
	return validateRunnerConfig(cfg)
}

// externalManager reports whether another process manages the functions.
func externalManager() (bool, error) {
	switch value := os.Getenv(functionmanager.ModeVariable); value {
	case "":
		return false, nil
	case functionmanager.ExternalMode:
		return true, nil
	default:
		return false, fmt.Errorf("invalid %s %q: the only accepted value is %q; leave it unset to manage functions in the bridge",
			functionmanager.ModeVariable, value, functionmanager.ExternalMode)
	}
}

func validateRunnerConfig(cfg *RunnerConfig) error {
	if cfg.Name == "" {
		return errors.New("name is required")
	}
	if !validConnectorType(cfg.Source.Type) {
		return fmt.Errorf("invalid source type %q", cfg.Source.Type)
	}
	if cfg.PollInterval <= 0 || cfg.BuildTimeout <= 0 || cfg.ReadyTimeout <= 0 || cfg.Timeout <= 0 {
		return errors.New("pollInterval, buildTimeout, readyTimeout, and timeout must be positive")
	}
	if cfg.MaxResponseBytes <= 0 || cfg.PidsLimit <= 0 {
		return errors.New("maxResponseBytes and pidsLimit must be positive")
	}
	return cfg.function(cfg.Env).Validate()
}

func validConnectorType(value string) bool {
	if value == "" {
		return false
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '-' && char != '_' {
			return false
		}
	}
	return true
}

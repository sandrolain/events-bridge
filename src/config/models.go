package config

import (
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

type EnvConfig struct {
	ConfigFilePath string `env:"EB_CONFIG_FILE_PATH" default:"/etc/events-bridge/config.yaml" validate:"omitempty,filepath"`
	// Optional: raw configuration content (YAML or JSON). If set, it takes precedence over ConfigFilePath.
	ConfigContent string `env:"EB_CONFIG_CONTENT" validate:"omitempty"`
	// Optional: explicit config format when using ConfigContent. One of: yaml, yml, json.
	ConfigFormat string `env:"EB_CONFIG_FORMAT" validate:"omitempty,oneof=yaml yml json"`
}

type Config struct {
	Source    connectors.SourceConfig   `yaml:"source" json:"source" validate:"required"`
	Runners   []connectors.RunnerConfig `yaml:"runners" json:"runners"`
	Workspace *WorkspaceConfig          `yaml:"workspace" json:"workspace"`
	Telemetry TelemetryConfig           `yaml:"telemetry" json:"telemetry"`
}

type TelemetryConfig struct {
	Metrics telemetry.MetricsConfig `yaml:"metrics" json:"metrics"`
}

type WorkspaceConfig struct {
	Repositories          map[string]string `yaml:"repositories" json:"repositories"`
	RepositoryMetadataKey string            `yaml:"repositoryMetadataKey" json:"repositoryMetadataKey"`
	CommitMetadataKey     string            `yaml:"commitMetadataKey" json:"commitMetadataKey"`
	TempDir               string            `yaml:"tempDir" json:"tempDir"`
	ReadPaths             []string          `yaml:"readPaths" json:"readPaths"`
	WritePaths            []string          `yaml:"writePaths" json:"writePaths"`
	MaxSnapshotBytes      int64             `yaml:"maxSnapshotBytes" json:"maxSnapshotBytes"`
	MaxReadBytes          int64             `yaml:"maxReadBytes" json:"maxReadBytes"`
	MaxWriteBytes         int64             `yaml:"maxWriteBytes" json:"maxWriteBytes"`
	MaxPatchBytes         int64             `yaml:"maxPatchBytes" json:"maxPatchBytes"`
}

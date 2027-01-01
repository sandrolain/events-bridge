package config

import (
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"time"
)

type EnvConfig struct {
	ValidateOnly   bool   `env:"-"`
	ConfigFilePath string `env:"EB_CONFIG_FILE_PATH" default:"/etc/events-bridge/config.yaml" validate:"omitempty"`
	// Optional: raw configuration content (YAML or JSON). If set, it takes precedence over ConfigFilePath.
	ConfigContent string `env:"EB_CONFIG_CONTENT" validate:"omitempty"`
	// Optional: explicit config format when using ConfigContent. One of: yaml, yml, json.
	ConfigFormat string `env:"EB_CONFIG_FORMAT" validate:"omitempty,oneof=yaml yml json"`
}

type AfterReplyConfig struct {
	Workers      int                       `yaml:"workers" json:"workers" validate:"gte=0"`
	QueueSize    int                       `yaml:"queueSize" json:"queueSize" validate:"gte=0"`
	Timeout      time.Duration             `yaml:"timeout" json:"timeout" validate:"gte=0"`
	DrainTimeout time.Duration             `yaml:"drainTimeout" json:"drainTimeout" validate:"gte=0"`
	Runners      []connectors.RunnerConfig `yaml:"runners" json:"runners" validate:"dive"`
}

// DeduplicationConfig skips events whose key was already processed. Keys are kept in memory.
type DeduplicationConfig struct {
	// Metadata names the metadata entry holding the key. Empty means the source message ID.
	Metadata string        `yaml:"metadata" json:"metadata"`
	TTL      time.Duration `yaml:"ttl" json:"ttl"`
	MaxKeys  int           `yaml:"maxKeys" json:"maxKeys"`
}

type OnFailureConfig struct {
	// Timeout bounds one failure delivery: the destination gate wait is excluded, and the
	// clock covers every destination runner and retry for that event. Zero selects
	// DefaultOnFailureTimeout.
	Timeout time.Duration             `yaml:"timeout" json:"timeout" validate:"gte=0"`
	Runners []connectors.RunnerConfig `yaml:"runners" json:"runners"`
}

type Config struct {
	Pipelines     []PipelineConfig           `yaml:"pipelines" json:"pipelines"`
	Broker        *BrokerConfig              `yaml:"broker" json:"broker"`
	Restart       *RestartConfig             `yaml:"restart" json:"restart"`
	AfterReply    *AfterReplyConfig          `yaml:"afterReply" json:"afterReply"`
	OnFailure     *OnFailureConfig           `yaml:"onFailure" json:"onFailure"`
	Deduplication *DeduplicationConfig       `yaml:"deduplication" json:"deduplication"`
	Source        connectors.SourceConfig    `yaml:"source" json:"source" validate:"required"`
	Runners       []connectors.RunnerConfig  `yaml:"runners" json:"runners"`
	Services      []connectors.ServiceConfig `yaml:"services" json:"services"`
	Workspace     *WorkspaceConfig           `yaml:"workspace" json:"workspace"`
	Telemetry     TelemetryConfig            `yaml:"telemetry" json:"telemetry"`
	Dashboard     DashboardConfig            `yaml:"dashboard" json:"dashboard"`
}

type BrokerConfig struct {
	Path         string         `yaml:"path" json:"path" validate:"required"`
	SyncInterval *time.Duration `yaml:"syncInterval" json:"syncInterval"`
	MaxPending   int            `yaml:"maxPending" json:"maxPending"`
}

type PipelineConfig struct {
	Name          string                    `yaml:"name" json:"name" validate:"required"`
	Source        connectors.SourceConfig   `yaml:"source" json:"source" validate:"required"`
	Runners       []connectors.RunnerConfig `yaml:"runners" json:"runners"`
	AfterReply    *AfterReplyConfig         `yaml:"afterReply" json:"afterReply"`
	OnFailure     *OnFailureConfig          `yaml:"onFailure" json:"onFailure"`
	Deduplication *DeduplicationConfig      `yaml:"deduplication" json:"deduplication"`
	Workspace     *WorkspaceConfig          `yaml:"workspace" json:"workspace"`
	Restart       *RestartConfig            `yaml:"restart" json:"restart"`
}

type RestartConfig struct {
	MaxRestarts  *int          `yaml:"maxRestarts" json:"maxRestarts"`
	Window       time.Duration `yaml:"window" json:"window"`
	InitialDelay time.Duration `yaml:"initialDelay" json:"initialDelay"`
	MaxDelay     time.Duration `yaml:"maxDelay" json:"maxDelay"`
}

type RestartSettings struct {
	MaxRestarts  int
	Window       time.Duration
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

type ResolvedPipeline struct {
	Name    string
	Restart RestartSettings
	Config  *Config
}

type DashboardConfig struct {
	Enabled         bool     `yaml:"enabled" json:"enabled"`
	EventManagement bool     `yaml:"eventManagement" json:"eventManagement"`
	AllowedHosts    []string `yaml:"allowedHosts" json:"allowedHosts"`
	Address         string   `yaml:"address" json:"address"`
	DatabasePath    string   `yaml:"databasePath" json:"databasePath"`
	Retention       string   `yaml:"retention" json:"retention"`
	MaxStorageBytes int64    `yaml:"maxStorageBytes" json:"maxStorageBytes"`
	MaxOutputBytes  int64    `yaml:"maxOutputBytes" json:"maxOutputBytes"`
	MetricsWindow   string   `yaml:"metricsWindow" json:"metricsWindow"`
	SampleInterval  string   `yaml:"sampleInterval" json:"sampleInterval"`
}

type TelemetryConfig struct {
	Metrics telemetry.MetricsConfig `yaml:"metrics" json:"metrics"`
	Traces  telemetry.TracesConfig  `yaml:"traces" json:"traces"`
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

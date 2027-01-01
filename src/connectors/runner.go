package connectors

import (
	"context"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

const NewRunnerMethodName = "NewRunner"
const NewRunnerConfigName = "NewRunnerConfig"

// NewFunctionManagerMethodName is exported by the function plugin. It takes the configuration of
// NewRunnerConfig.
const NewFunctionManagerMethodName = "NewFunctionManager"

type Runner interface {
	Process(context.Context, *message.RunnerInput) error
	Close() error
}

// FunctionManager keeps a function running for runners in other processes, until Close.
type FunctionManager interface {
	FaultAware
	Close() error
}

// TracePropagationProvider reports whether a runner injects W3C Trace Context
// into its configured transport carrier.
type TracePropagationProvider interface {
	TracePropagationSupported() bool
}

// ServiceConsumer accepts the per-runner service grants resolved by the bridge.
type ServiceConsumer interface {
	ConfigureServices(map[string]ServiceBinding) error
}

type ServiceBinding struct {
	Operations     map[string]bool
	KeyValue       KeyValueReader
	KeyValueWriter KeyValueWriter
	Query          QueryExecutor
	Exec           CommandExecutor
}

type RunnerConfig struct {
	Type        string                        `yaml:"type" json:"type"`
	CaptureLogs bool                          `yaml:"captureLogs" json:"captureLogs"`
	Routines    int                           `yaml:"routines" json:"routines" validate:"omitempty,min=1"`
	Retry       RunnerRetryConfig             `yaml:"retry" json:"retry"`
	OnError     string                        `yaml:"onError" json:"onError" validate:"omitempty,oneof=redeliver continue"`
	Options     map[string]any                `yaml:"options" json:"options"`
	Route       *RunnerRouteConfig            `yaml:"route,omitempty" json:"route,omitempty"`
	IfExpr      string                        `yaml:"ifExpr" json:"ifExpr" validate:"omitempty"`
	FilterExpr  string                        `yaml:"filterExpr" json:"filterExpr" validate:"omitempty"`
	Services    map[string]RunnerServiceGrant `yaml:"services" json:"services"`
}

// RunnerRouteConfig selects a runner when every configured event metadata value matches.
type RunnerRouteConfig struct {
	Metadata map[string]string `yaml:"metadata" json:"metadata" validate:"required,min=1"`
}

// RunnerRetryConfig controls retries of one runner's Process call. MaxAttempts
// includes the initial call; zero preserves the single-attempt default.
type RunnerRetryConfig struct {
	MaxAttempts  int           `yaml:"maxAttempts" json:"maxAttempts" validate:"omitempty,min=1,max=10"`
	InitialDelay time.Duration `yaml:"initialDelay" json:"initialDelay" validate:"omitempty,gte=0"`
	MaxDelay     time.Duration `yaml:"maxDelay" json:"maxDelay" validate:"omitempty,gte=0"`
	// MaxElapsed is how long temporary errors are retried, counted from the first call. Zero
	// disables it. With MaxElapsed, a zero MaxAttempts means no limit on the number of calls.
	MaxElapsed time.Duration `yaml:"maxElapsed" json:"maxElapsed" validate:"omitempty,gte=0"`
}

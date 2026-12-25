package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/sdk/evbf"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/function/internal/build"
	"github.com/sandrolain/events-bridge/src/connectors/function/internal/release"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/subprocess"
	"github.com/sandrolain/events-bridge/src/utils"
)

const (
	defaultBuildTimeout      = 5 * time.Minute
	defaultInvokeTimeout     = 30 * time.Second
	defaultPollInterval      = time.Minute
	defaultFunctionMaxOutput = int64(1 << 20)
	defaultSourceMaxFiles    = 10000
	defaultSourceMaxBytes    = int64(256 << 20)
	defaultEnvelopeBytes     = int64(1 << 20)
	defaultFunctionBodyBytes = int64(10 << 20)
	defaultFrameTotalBytes   = int64(11<<20 + 8)
)

type RunnerConfig struct {
	Source               connectors.BuildSourceConfig `mapstructure:"source" validate:"required"`
	Runtime              string                       `mapstructure:"runtime" validate:"required,oneof=go typescript"`
	ReleasePath          string                       `mapstructure:"releasePath" validate:"required"`
	TypeScriptEntryPoint string                       `mapstructure:"typescriptEntryPoint"`
	BuildTimeout         time.Duration                `mapstructure:"buildTimeout" default:"5m" validate:"gt=0"`
	InvokeTimeout        time.Duration                `mapstructure:"invokeTimeout" default:"30s" validate:"gt=0"`
	// BuildSandbox selects where the toolchain runs: the process mode (default) or the container mode.
	BuildSandbox build.Sandbox `mapstructure:"buildSandbox"`
	// MemoryLimit caps the address space of each invocation in bytes (0 means no limit). Linux only.
	MemoryLimit int64 `mapstructure:"memoryLimit" validate:"gte=0"`
	// CPUTime caps the CPU time of each invocation (0 means no limit). Linux only.
	CPUTime             time.Duration     `mapstructure:"cpuTime" validate:"gte=0"`
	PollInterval        time.Duration     `mapstructure:"pollInterval" default:"1m" validate:"gte=0"`
	MaxBuildOutputBytes int64             `mapstructure:"maxBuildOutputBytes" default:"1048576" validate:"gt=0"`
	MaxSourceFiles      int               `mapstructure:"maxSourceFiles" default:"10000" validate:"gt=0"`
	MaxSourceBytes      int64             `mapstructure:"maxSourceBytes" default:"268435456" validate:"gt=0"`
	MaxEnvelopeBytes    int64             `mapstructure:"maxEnvelopeBytes" default:"1048576" validate:"gt=0"`
	MaxBodyBytes        int64             `mapstructure:"maxBodyBytes" default:"10485760" validate:"gt=0"`
	MaxFrameBytes       int64             `mapstructure:"maxFrameBytes" default:"11534344" validate:"gt=0"`
	CaptureOutput       bool              `mapstructure:"captureOutput"`
	BuildEnvironment    map[string]string `mapstructure:"buildEnvironment"`
	Environment         map[string]string `mapstructure:"environment"`
}

func (cfg *RunnerConfig) NestedPlugins() []connectors.NestedPlugin {
	return []connectors.NestedPlugin{{
		Name: "source", Type: cfg.Source.Type, Options: cfg.Source.Options,
		Method: connectors.NewBuildSourceMethodName, ConfigMethod: connectors.NewBuildSourceConfigName,
	}}
}

type FunctionRunner struct {
	connectors.FaultGuard
	cfg       *RunnerConfig
	provider  connectors.BuildSource
	store     *release.Store
	logger    *slog.Logger
	ctx       context.Context
	cancel    context.CancelFunc
	pollDone  chan struct{}
	buildMu   sync.Mutex
	closeOnce sync.Once
}

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateRunnerConfig(cfg); err != nil {
		return nil, err
	}
	provider, err := loadBuildSource(cfg.Source)
	if err != nil {
		return nil, err
	}
	store, err := release.OpenStore(cfg.ReleasePath)
	if err != nil {
		return nil, errors.Join(err, closeBuildSource(provider))
	}
	ctx, cancel := context.WithCancel(context.Background())
	runner := &FunctionRunner{
		cfg: cfg, provider: provider, store: store,
		logger: slog.Default().With("context", "Function Runner"),
		ctx:    ctx, cancel: cancel, pollDone: make(chan struct{}),
	}
	_, activeErr := store.Current()
	hasActive := activeErr == nil
	if activeErr != nil && !errors.Is(activeErr, os.ErrNotExist) {
		cancel()
		return nil, errors.Join(fmt.Errorf("load active function release: %w", activeErr), closeBuildSource(provider))
	}
	if err := runner.refresh(ctx); err != nil {
		if !hasActive {
			cancel()
			return nil, errors.Join(fmt.Errorf("build initial function release: %w", err), closeBuildSource(provider))
		}
		runner.logger.Error("function refresh failed; retaining active release", "error", err)
	}
	if cfg.Source.Type == "git" {
		go runner.pollGitBranch()
	} else {
		close(runner.pollDone)
	}
	return runner, nil
}

func closeBuildSource(provider connectors.BuildSource) error {
	if err := provider.Close(); err != nil {
		return fmt.Errorf("close build-source provider: %w", err)
	}
	return nil
}

func validateRunnerConfig(cfg *RunnerConfig) error {
	if err := cfg.BuildSandbox.Validate(); err != nil {
		return fmt.Errorf("buildSandbox: %w", err)
	}
	if (cfg.MemoryLimit > 0 || cfg.CPUTime > 0) && runtime.GOOS != "linux" {
		return errors.New("memoryLimit and cpuTime are supported on Linux only")
	}
	if !validConnectorType(cfg.Source.Type) {
		return fmt.Errorf("invalid build-source type %q", cfg.Source.Type)
	}
	if cfg.Runtime != build.RuntimeGo && cfg.Runtime != build.RuntimeTypeScript {
		return fmt.Errorf("runtime must be %q or %q", build.RuntimeGo, build.RuntimeTypeScript)
	}
	if cfg.Runtime == build.RuntimeTypeScript && cfg.TypeScriptEntryPoint == "" {
		return errors.New("typescriptEntryPoint is required for TypeScript functions")
	}
	if cfg.TypeScriptEntryPoint != "" && (filepath.IsAbs(cfg.TypeScriptEntryPoint) || !filepath.IsLocal(cfg.TypeScriptEntryPoint)) {
		return errors.New("typescriptEntryPoint must be a relative path inside the build workspace")
	}
	if !filepath.IsAbs(cfg.ReleasePath) || filepath.Clean(cfg.ReleasePath) != cfg.ReleasePath {
		return errors.New("releasePath must be an absolute, clean path")
	}
	if cfg.BuildTimeout <= 0 {
		cfg.BuildTimeout = defaultBuildTimeout
	}
	if cfg.InvokeTimeout <= 0 {
		cfg.InvokeTimeout = defaultInvokeTimeout
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.PollInterval < 0 {
		return errors.New("pollInterval must not be negative")
	}
	if err := validateRunnerLimits(cfg); err != nil {
		return err
	}
	if cfg.Source.Type != "git" && cfg.PollInterval != defaultPollInterval {
		return errors.New("pollInterval is only configurable for Git build sources")
	}
	return nil
}

func validateRunnerLimits(cfg *RunnerConfig) error {
	if cfg.MaxBuildOutputBytes <= 0 {
		cfg.MaxBuildOutputBytes = defaultFunctionMaxOutput
	}
	if cfg.MaxSourceFiles <= 0 {
		cfg.MaxSourceFiles = defaultSourceMaxFiles
	}
	if cfg.MaxSourceBytes <= 0 {
		cfg.MaxSourceBytes = defaultSourceMaxBytes
	}
	if cfg.MaxEnvelopeBytes <= 0 {
		cfg.MaxEnvelopeBytes = defaultEnvelopeBytes
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultFunctionBodyBytes
	}
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = defaultFrameTotalBytes
	}
	if cfg.MaxEnvelopeBytes > int64(^uint32(0)) || cfg.MaxBodyBytes > int64(^uint(0)>>1) || cfg.MaxFrameBytes > int64(^uint(0)>>1) {
		return errors.New("function protocol limits exceed platform bounds")
	}
	if cfg.MaxFrameBytes <= cfg.MaxEnvelopeBytes+8 || cfg.MaxBodyBytes > cfg.MaxFrameBytes-cfg.MaxEnvelopeBytes-8 {
		return errors.New("maxFrameBytes must contain the configured envelope and body limits")
	}
	return nil
}

func loadBuildSource(cfg connectors.BuildSourceConfig) (connectors.BuildSource, error) {
	path, err := utils.ConnectorPluginPath(cfg.Type)
	if err != nil {
		return nil, err
	}
	provider, err := utils.LoadPluginAndConfig[connectors.BuildSource](path, connectors.NewBuildSourceMethodName, connectors.NewBuildSourceConfigName, cfg.Options)
	if err != nil {
		return nil, fmt.Errorf("load %q build-source provider: %w", cfg.Type, err)
	}
	return provider, nil
}

func (r *FunctionRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		return fmt.Errorf("read event metadata: %w", err)
	}
	data, err := input.GetData()
	if err != nil {
		return fmt.Errorf("read event data: %w", err)
	}
	invocation := release.InvocationRequest{
		ID: input.GetID(), Data: data, Metadata: metadata,
	}
	if request := input.GetHTTPRequest(); request != nil {
		invocation.HTTP = &release.HTTPRequest{
			Method: request.Method, Path: request.Path, Query: request.Query,
			Headers: request.Headers, RequestID: string(request.ID),
		}
	}
	active, err := r.store.Current()
	if err != nil {
		return fmt.Errorf("get active function release: %w", err)
	}
	config := r.invokeConfig()
	if sink := connectors.LogSinkFromContext(ctx); sink != nil && r.cfg.CaptureOutput {
		config.Logs = func(stream string) io.Writer { return sink.Writer(stream) }
	}
	response, err := release.Invoke(ctx, active, invocation, config)
	if err != nil {
		return err
	}
	input.SetData(response.Data)
	input.SetMetadata(metadata)
	input.MergeMetadata(response.Metadata)
	if response.HTTP != nil {
		input.SetResponse(&message.Response{StatusCode: response.HTTP.Status, Headers: response.HTTP.Headers, Body: response.HTTP.Body})
	}
	return nil
}

func (r *FunctionRunner) Close() error {
	var closeErr error
	r.closeOnce.Do(func() {
		r.cancel()
		<-r.pollDone
		closeErr = r.provider.Close()
	})
	return closeErr
}

func (r *FunctionRunner) refresh(parent context.Context) error {
	r.buildMu.Lock()
	defer r.buildMu.Unlock()
	ctx, cancel := context.WithTimeout(parent, r.cfg.BuildTimeout)
	defer cancel()
	fingerprint, err := r.buildFingerprint()
	if err != nil {
		return err
	}
	if provider, ok := r.provider.(connectors.RevisionProvider); ok {
		revision, revisionErr := provider.Revision(ctx)
		if revisionErr != nil {
			return fmt.Errorf("resolve function source revision: %w", revisionErr)
		}
		if current, currentErr := r.store.Current(); currentErr == nil && current.SourceRevision == revision && current.BuildFingerprint == fingerprint {
			return nil
		}
	}
	snapshotRoot := filepath.Join(r.cfg.ReleasePath, "snapshots")
	if err := os.MkdirAll(snapshotRoot, 0o700); err != nil {
		return fmt.Errorf("create function snapshot workspace: %w", err)
	}
	snapshotDirectory, err := os.MkdirTemp(snapshotRoot, "source-")
	if err != nil {
		return fmt.Errorf("create function snapshot directory: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(snapshotDirectory); err != nil {
			r.logger.Warn("remove function source snapshot", "error", err)
		}
	}()
	source, err := r.provider.Snapshot(ctx, snapshotDirectory)
	if err != nil {
		return fmt.Errorf("acquire function source snapshot: %w", err)
	}
	if source.Revision == "" || filepath.Clean(source.Directory) != filepath.Clean(snapshotDirectory) {
		return errors.New("build-source provider returned an invalid snapshot identity or directory")
	}
	id := releaseID(source.Revision, fingerprint)
	current, currentErr := r.store.Current()
	if currentErr == nil && current.ID == id {
		return nil
	}
	if currentErr != nil && !errors.Is(currentErr, os.ErrNotExist) {
		return fmt.Errorf("read current release before refresh: %w", currentErr)
	}
	releasePath := filepath.Join(r.cfg.ReleasePath, "releases", id)
	if _, err := os.Lstat(releasePath); err == nil {
		if err := r.store.Activate(id); err != nil {
			return fmt.Errorf("activate previously validated release %q: %w", id, err)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect existing release: %w", err)
	}
	stage, err := r.store.Stage()
	if err != nil {
		return fmt.Errorf("create function build candidate: %w", err)
	}
	defer func() {
		if _, err := os.Lstat(stage); err == nil {
			if cleanupErr := r.store.Discard(stage); cleanupErr != nil {
				r.logger.Error("remove failed function candidate", "error", cleanupErr)
			}
		}
	}()
	return r.buildAndPublish(ctx, source, stage, id, fingerprint)
}

func (r *FunctionRunner) buildAndPublish(ctx context.Context, source connectors.BuildSnapshot, stage, id, fingerprint string) error {
	built, diagnostics, err := build.Build(ctx, build.BuildSpec{
		Runtime:              r.cfg.Runtime,
		SourceDirectory:      source.Directory,
		CandidateDirectory:   stage,
		TypeScriptEntryPoint: r.cfg.TypeScriptEntryPoint,
		Timeout:              r.cfg.BuildTimeout,
		MaxOutputBytes:       r.cfg.MaxBuildOutputBytes,
		MaxSourceFiles:       r.cfg.MaxSourceFiles,
		MaxSourceBytes:       r.cfg.MaxSourceBytes,
		Environment:          r.cfg.BuildEnvironment,
		CacheDirectory:       filepath.Join(r.cfg.ReleasePath, "build-cache"),
		Sandbox:              r.cfg.BuildSandbox,
	})
	if err != nil {
		r.logger.Error("function build failed", "revision", source.Revision, "outputBytes", len(diagnostics.Output), "outputTruncated", diagnostics.Truncated, "error", err)
		return err
	}
	var executable string
	entryPoint := built.EntryPoint
	if r.cfg.Runtime == build.RuntimeGo {
		executable, err = filepath.Rel(stage, built.Executable)
	} else {
		executable = "node"
		entryPoint, err = filepath.Rel(stage, built.EntryPoint)
	}
	if err != nil || !filepath.IsLocal(executable) || (entryPoint != "" && !filepath.IsLocal(entryPoint)) {
		return errors.New("built function paths escaped the candidate directory")
	}
	candidate := release.Release{ID: id, Directory: stage, Runtime: r.cfg.Runtime, Executable: executable, EntryPoint: entryPoint}
	if err := release.SmokeTest(ctx, candidate, r.invokeConfig()); err != nil {
		return fmt.Errorf("smoke-test function candidate: %w", err)
	}
	if _, err := r.store.Publish(stage, id, r.cfg.Runtime, executable, entryPoint, source.Revision, fingerprint); err != nil {
		return fmt.Errorf("publish function release: %w", err)
	}
	return nil
}

type watchedRefreshError struct{ error }

func (e watchedRefreshError) Unwrap() error { return e.error }

func (r *FunctionRunner) pollGitBranch() {
	defer close(r.pollDone)
	defer r.Recover("function Git poll")
	if watcher, ok := r.provider.(connectors.RevisionWatcher); ok {
		// The source owns its polling; each change triggers a refresh.
		if err := watcher.WatchRevisions(r.ctx, r.cfg.PollInterval,
			func(string) error {
				if err := r.refresh(r.ctx); err != nil && r.ctx.Err() == nil {
					return watchedRefreshError{err}
				}
				return nil
			},
			func(err error) {
				if r.ctx.Err() != nil {
					return
				}
				if refreshErr, ok := errors.AsType[watchedRefreshError](err); ok {
					r.logger.Error("Git function refresh failed; retaining active release", "error", refreshErr.error)
					return
				}
				r.logger.Warn("Git revision check failed", "error", err)
			},
		); err != nil && r.ctx.Err() == nil {
			r.logger.Warn("Git revision watcher stopped", "error", err)
		}
		return
	}
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			if err := r.refresh(r.ctx); err != nil && r.ctx.Err() == nil {
				r.logger.Error("Git function refresh failed; retaining active release", "error", err)
			}
		}
	}
}

func (r *FunctionRunner) invokeConfig() release.InvokeConfig {
	return release.InvokeConfig{
		Timeout: r.cfg.InvokeTimeout,
		ProtocolLimits: evbf.Limits{
			MaxEnvelopeBytes: uint32(r.cfg.MaxEnvelopeBytes), // #nosec G115 -- config validation caps this at uint32 max.
			MaxBodyBytes:     uint64(r.cfg.MaxBodyBytes),     // #nosec G115 -- config validation rejects negative values.
			MaxTotalBytes:    uint64(r.cfg.MaxFrameBytes),    // #nosec G115 -- config validation rejects negative values.
		},
		Environment: r.cfg.Environment,
		Resources: subprocess.Limits{
			AddressSpace: uint64(r.cfg.MemoryLimit), // #nosec G115 -- config validation rejects negative values.
			CPUTime:      r.cfg.CPUTime,
		},
	}
}

func (r *FunctionRunner) buildFingerprint() (string, error) {
	data, err := json.Marshal(struct {
		Runtime string            `json:"runtime"`
		Entry   string            `json:"entry"`
		Env     map[string]string `json:"environment"`
	}{Runtime: r.cfg.Runtime, Entry: r.cfg.TypeScriptEntryPoint, Env: r.cfg.BuildEnvironment})
	if err != nil {
		return "", fmt.Errorf("fingerprint function build configuration: %w", err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func releaseID(revision, fingerprint string) string {
	revisionHash := sha256.Sum256([]byte(revision))
	return "source-" + hex.EncodeToString(revisionHash[:8]) + "-build-" + fingerprint[:16]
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

var _ connectors.Runner = (*FunctionRunner)(nil)

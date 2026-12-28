package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/function/internal/invoke"
	"github.com/sandrolain/events-bridge/src/functionmanager"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

var _ connectors.Runner = (*FunctionRunner)(nil)

// openSource loads the build source of a function. Tests replace it.
var openSource = loadBuildSource

// FunctionRunner calls one function and manages its versions. A missing function does not stop the
// bridge: its calls fail with a temporary error until it exists.
type FunctionRunner struct {
	connectors.FaultGuard
	cfg     *RunnerConfig
	client  *invoke.Client
	manager *functionmanager.Manager
}

func NewRunnerConfig() any { return new(RunnerConfig) }

// NewRunner does only fast local work. The function is built and replaced in the background.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateRunnerConfig(cfg); err != nil {
		return nil, err
	}
	env, err := resolveEnv(cfg.Env)
	if err != nil {
		return nil, fmt.Errorf("function %q: %w", cfg.Name, err)
	}
	sourceConfig, err := cfg.completedSource()
	if err != nil {
		return nil, fmt.Errorf("function %q: %w", cfg.Name, err)
	}
	lock, err := functionmanager.AcquireLock(cfg.SocketDir, cfg.Name)
	if err != nil {
		return nil, err
	}
	source, err := openSource(sourceConfig)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("function %q: %w", cfg.Name, err), lock.Release())
	}
	runner := &FunctionRunner{
		cfg: cfg,
		client: invoke.New(invoke.Config{
			SocketDir: cfg.SocketDir, Name: cfg.Name, Timeout: cfg.Timeout,
			MaxResponseBytes: cfg.MaxResponseBytes,
		}),
	}
	runner.manager = functionmanager.StartManager(functionmanager.ManagerConfig{
		Function: cfg.function(env), Source: source, Lock: lock,
		PollInterval: cfg.PollInterval, CallTimeout: cfg.Timeout,
		Logger: slog.Default().With("context", "Function Manager", "function", cfg.Name),
		Faults: &runner.FaultGuard,
	})
	return runner, nil
}

func resolveEnv(configured map[string]string) (map[string]string, error) {
	env := make(map[string]string, len(configured))
	for name, value := range configured {
		resolved, err := secrets.Resolve(value)
		if err != nil {
			return nil, fmt.Errorf("resolve environment variable %q: %w", name, err)
		}
		env[name] = resolved
	}
	return env, nil
}

func loadBuildSource(cfg connectors.BuildSourceConfig) (connectors.BuildSource, error) {
	path, err := utils.ConnectorPluginPath(cfg.Type)
	if err != nil {
		return nil, err
	}
	source, err := utils.LoadPluginAndConfig[connectors.BuildSource](path, connectors.NewBuildSourceMethodName, connectors.NewBuildSourceConfigName, cfg.Options)
	if err != nil {
		return nil, fmt.Errorf("load %q build source: %w", cfg.Type, err)
	}
	return source, nil
}

func (r *FunctionRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	metadata, data, err := input.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("read event for function %q: %w", r.cfg.Name, err)
	}
	header, err := encodeMetadata(selectMetadata(metadata, input.CredentialMetadataKeys(), r.cfg.ForwardMetadata))
	if err != nil {
		return message.Permanent(fmt.Errorf("function %q: %w", r.cfg.Name, err))
	}
	request := invoke.Request{
		EventID: eventID(input.GetID()), Metadata: header, Body: data, Trace: message.W3CTraceHeaders(ctx),
	}
	if original := input.GetHTTPRequest(); original != nil {
		request.Query = original.Query
	}
	response, err := r.client.Invoke(ctx, request)
	if err != nil {
		return err
	}
	return r.applyResponse(input, response)
}

func (r *FunctionRunner) applyResponse(input *message.RunnerInput, response invoke.Response) error {
	reply := response.Header.Get("Eb-Reply") == "true"
	if !reply {
		if err := statusError(r.cfg.Name, response.Status); err != nil {
			return err
		}
	} else if response.Status < 200 || response.Status > 599 {
		return message.Permanent(fmt.Errorf("function %q replied with invalid status %d", r.cfg.Name, response.Status))
	}
	metadata, err := decodeMetadata(response.Header.Get("Eb-Metadata"))
	if err != nil {
		return message.Permanent(fmt.Errorf("function %q returned status %d: %w", r.cfg.Name, response.Status, err))
	}
	if reply {
		input.SetResponse(&message.Response{
			StatusCode: response.Status, Headers: replyHeaders(response.Header), Body: response.Body,
		})
	} else {
		input.SetData(response.Body)
	}
	if len(metadata) > 0 {
		input.MergeMetadata(metadata)
	}
	return nil
}

// Close stops the manager, which removes the containers that it started.
func (r *FunctionRunner) Close() error { return r.manager.Close() }

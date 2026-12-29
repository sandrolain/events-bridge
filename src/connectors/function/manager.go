package main

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"

	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/functionmanager"
)

var _ connectors.FunctionManager = (*separateManager)(nil)

// separateManager is the manager of a function in a function-manager process.
type separateManager struct {
	connectors.FaultGuard
	manager *functionmanager.Manager
}

// NewFunctionManager manages a function for runners in other processes, whatever the value of
// EB_FUNCTION_MANAGER: both processes can share one environment. Close leaves the function running.
func NewFunctionManager(anyCfg any) (connectors.FunctionManager, error) {
	cfg, err := checkedConfig(anyCfg)
	if err != nil {
		return nil, err
	}
	result := new(separateManager)
	if result.manager, err = startManager(cfg, &result.FaultGuard, true); err != nil {
		return nil, err
	}
	return result, nil
}

func (m *separateManager) Close() error { return m.manager.Close() }

// startManager resolves the secrets of a function, locks it, loads its source and manages it.
func startManager(cfg *RunnerConfig, faults *connectors.FaultGuard, keepRunning bool) (*functionmanager.Manager, error) {
	env, err := resolveSecrets(cfg)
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
	return functionmanager.StartManager(functionmanager.ManagerConfig{
		Function: cfg.function(env), Source: source, Lock: lock,
		PollInterval: cfg.PollInterval, CallTimeout: cfg.Timeout, KeepRunning: keepRunning,
		Logger: slog.Default().With("context", "Function Manager", "function", cfg.Name),
		Faults: faults,
	}), nil
}

// resolveSecrets returns the environment of the function, and reports every secret that is missing.
// The source resolves its own options later, so their variables are only checked.
func resolveSecrets(cfg *RunnerConfig) (map[string]string, error) {
	env, err := resolveEnv(cfg.Env)
	return env, errors.Join(err, errors.Join(unsetVariables("source.options", cfg.Source.Options)...))
}

func resolveEnv(configured map[string]string) (map[string]string, error) {
	env := make(map[string]string, len(configured))
	var failures []error
	for _, name := range slices.Sorted(maps.Keys(configured)) {
		if unset := unsetVariables("env."+name, configured[name]); unset != nil {
			failures = append(failures, unset...)
			continue
		}
		resolved, err := secrets.Resolve(configured[name])
		if err != nil {
			failures = append(failures, fmt.Errorf("resolve environment variable %q: %w", name, err))
		}
		env[name] = resolved
	}
	return env, errors.Join(failures...)
}

// unsetVariables reports the env: references of an option, at any depth, to variables that are not set.
// secrets.Resolve returns an empty value for them.
func unsetVariables(option string, value any) []error {
	var failures []error
	switch v := reflect.ValueOf(value); v.Kind() {
	case reflect.String:
		if name, ok := strings.CutPrefix(strings.TrimSpace(v.String()), "env:"); ok {
			if _, set := os.LookupEnv(name); !set {
				failures = append(failures, fmt.Errorf("%s: environment variable %q is not set", option, name))
			}
		}
	case reflect.Map:
		entries := make(map[string]any, v.Len())
		for _, key := range v.MapKeys() {
			entries[fmt.Sprint(key)] = v.MapIndex(key).Interface()
		}
		for _, key := range slices.Sorted(maps.Keys(entries)) {
			failures = append(failures, unsetVariables(option+"."+key, entries[key])...)
		}
	case reflect.Slice:
		for i := range v.Len() {
			failures = append(failures, unsetVariables(fmt.Sprintf("%s[%d]", option, i), v.Index(i).Interface())...)
		}
	}
	return failures
}

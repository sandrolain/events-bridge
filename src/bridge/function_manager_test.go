package bridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func functionConfig(name string) connectors.RunnerConfig {
	return connectors.RunnerConfig{Type: "function", Options: map[string]any{"name": name}}
}

type fakeManager struct {
	connectors.FaultGuard
	close func() error
}

func (m *fakeManager) Close() error { return m.close() }

// useFakeManagers replaces the function plugin with construct, by function name.
func useFakeManagers(t *testing.T, construct func(name string) (connectors.FunctionManager, error)) {
	t.Helper()
	previous := openFunctionManager
	openFunctionManager = func(cfg connectors.RunnerConfig) (connectors.FunctionManager, error) {
		name, _ := cfg.Options["name"].(string)
		return construct(name)
	}
	t.Cleanup(func() { openFunctionManager = previous })
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestFunctionRunnersOfEveryStageAndPipeline(t *testing.T) {
	other := connectors.RunnerConfig{Type: "missing-runner"}
	upper := functionConfig("upper")
	upper.Type = "Function"
	cfg := &config.Config{Pipelines: []config.PipelineConfig{
		{Name: "orders", Runners: []connectors.RunnerConfig{other, functionConfig("a")},
			AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{upper}},
			OnFailure:  &config.OnFailureConfig{Runners: []connectors.RunnerConfig{functionConfig("c")}}},
		{Name: "invoices", Runners: []connectors.RunnerConfig{functionConfig("d")}},
	}}
	var labels []string
	for _, runner := range functionRunners(cfg) {
		labels = append(labels, runner.label)
	}
	require.Equal(t, []string{
		`pipeline "orders": runner 1 (function)`,
		`pipeline "orders": afterReply runner 0 (Function)`,
		`pipeline "orders": onFailure runner 0 (function)`,
		`pipeline "invoices": runner 0 (function)`,
	}, labels)

	single := &config.Config{Runners: []connectors.RunnerConfig{functionConfig("a")}}
	require.Equal(t, "runner 0 (function)", functionRunners(single)[0].label)
}

func TestRunFunctionManagerWithoutFunctions(t *testing.T) {
	err := RunFunctionManager(t.Context(), &config.Config{Runners: []connectors.RunnerConfig{{Type: "pass"}}}, quietLogger())
	require.ErrorContains(t, err, "no function runner")
}

func TestRunFunctionManagerClosesTheOthersWhenOneFails(t *testing.T) {
	var mu sync.Mutex
	var closed []string
	useFakeManagers(t, func(name string) (connectors.FunctionManager, error) {
		if strings.HasPrefix(name, "bad") {
			return nil, errors.New("missing value of " + name)
		}
		return &fakeManager{close: func() error {
			mu.Lock()
			defer mu.Unlock()
			closed = append(closed, name)
			return nil
		}}, nil
	})
	cfg := &config.Config{Runners: []connectors.RunnerConfig{
		functionConfig("good"), functionConfig("bad-one"), functionConfig("fine"), functionConfig("bad-two"),
	}}
	err := RunFunctionManager(t.Context(), cfg, quietLogger())
	require.ErrorContains(t, err, "runner 1 (function): missing value of bad-one")
	require.ErrorContains(t, err, "runner 3 (function): missing value of bad-two")
	require.ElementsMatch(t, []string{"good", "fine"}, closed)
}

// meetingManagers close only when all of them are closing, so a sequential close times out.
func meetingManagers(t *testing.T, names ...string) map[string]*fakeManager {
	t.Helper()
	var closing sync.WaitGroup
	closing.Add(len(names))
	met := make(chan struct{})
	go func() { closing.Wait(); close(met) }()
	managers := map[string]*fakeManager{}
	for _, name := range names {
		managers[name] = &fakeManager{close: func() error {
			closing.Done()
			select {
			case <-met:
				return nil
			case <-time.After(5 * time.Second):
				return errors.New("closed one at a time")
			}
		}}
	}
	useFakeManagers(t, func(name string) (connectors.FunctionManager, error) { return managers[name], nil })
	return managers
}

func TestRunFunctionManagerStops(t *testing.T) {
	cfg := &config.Config{Runners: []connectors.RunnerConfig{functionConfig("a"), functionConfig("b")}}
	t.Run("on cancellation", func(t *testing.T) {
		meetingManagers(t, "a", "b")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, RunFunctionManager(ctx, cfg, quietLogger()))
	})
	t.Run("on a fault", func(t *testing.T) {
		managers := meetingManagers(t, "a", "b")
		done := make(chan error, 1)
		go func() { done <- RunFunctionManager(t.Context(), cfg, quietLogger()) }()
		for {
			managers["b"].Fail("test", errors.New("broken")) // a no-op until the handler is set
			select {
			case err := <-done:
				require.ErrorContains(t, err, "runner 1 (function): connector fault during test")
				require.NotContains(t, err.Error(), "one at a time")
				return
			case <-time.After(time.Millisecond):
			}
		}
	})
}

// The real function plugin, with no other plugin of the configuration and none of its secrets.
func TestRunFunctionManagerWithThePlugin(t *testing.T) {
	if raceEnabled {
		t.Skip("plugins are built without the race detector")
	}
	useValidationPlugins(t)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\n"), 0o700)) //nolint:gosec // the test CLI
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	root, err := os.MkdirTemp("/tmp", "fnm")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	function := func(name string, env map[string]any) connectors.RunnerConfig {
		return connectors.RunnerConfig{Type: "function", Options: map[string]any{
			"name": name, "socketDir": root, "env": env,
			"source": map[string]any{"type": "filesystem", "options": map[string]any{"path": t.TempDir()}},
		}}
	}
	secret := map[string]any{"password": "env:FNBRIDGE_UNSET", "file": "file:/nonexistent/fnbridge"} //nolint:gosec // references, not credentials
	cfg := &config.Config{
		Source:   connectors.SourceConfig{Type: "no-such-source", Options: secret},
		Services: []connectors.ServiceConfig{{Name: "s", Type: "no-such-service", Options: secret}},
		Runners:  []connectors.RunnerConfig{{Type: "no-such-runner", Options: secret}, function("first", nil), function("second", nil)},
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 2 { // the locks are free again
		require.NoError(t, RunFunctionManager(ctx, cfg, quietLogger()))
	}

	t.Setenv("FNBRIDGE_SET", "bridge-secret-value")
	cfg.Runners = append(cfg.Runners, function("third", map[string]any{
		"A": "env:FNBRIDGE_UNSET", "B": "env:FNBRIDGE_SET",
	}))
	err = RunFunctionManager(ctx, cfg, quietLogger())
	require.ErrorContains(t, err, `runner 3 (function): function "third": env.A: environment variable "FNBRIDGE_UNSET" is not set`)
	require.NotContains(t, err.Error(), "bridge-secret-value")

	cfg.Runners = cfg.Runners[:3]
	require.NoError(t, RunFunctionManager(ctx, cfg, quietLogger()))
}

// slowRunner takes a while to close, like a function container. It records when it was closed.
type slowRunner struct {
	delay  time.Duration
	err    error
	panics bool
	closed time.Time
}

func (*slowRunner) Process(context.Context, *message.RunnerInput) error { return nil }

func (r *slowRunner) Close() error {
	time.Sleep(r.delay)
	r.closed = time.Now()
	if r.panics {
		panic("close failed")
	}
	return r.err
}

type slowService struct {
	connectors.Service
	closed time.Time
}

func (s *slowService) Close() error {
	s.closed = time.Now()
	return nil
}

func TestCloseStopsFunctionsTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		item := func(kind string, runner *slowRunner) RunnerItem {
			return RunnerItem{Runner: runner, Config: connectors.RunnerConfig{Type: kind}}
		}
		functions := []*slowRunner{{delay: 8 * time.Second}, {delay: 8 * time.Second}, {delay: 8 * time.Second}, {delay: 8 * time.Second}}
		others := []*slowRunner{{delay: time.Second}, {delay: time.Second}}
		service := &slowService{}
		b := &EventsBridge{
			cfg: &config.Config{}, logger: quietLogger(),
			services:          map[string]connectors.Service{"cache": service},
			runners:           []RunnerItem{item("function", functions[0]), item("http", others[0]), item("Function", functions[1])},
			afterReplyRunners: []RunnerItem{item("function", functions[2]), item("http", others[1])},
			onFailureRunners:  []RunnerItem{item("function", functions[3])},
		}

		require.NoError(t, b.Close())
		// One after the other, the functions of every stage would need 32 seconds, more than a pipeline has.
		require.Less(t, time.Since(start), 11*time.Second)
		require.Equal(t, start.Add(time.Second), others[0].closed, "the other runners keep their order")
		require.Equal(t, start.Add(2*time.Second), others[1].closed)
		for _, function := range functions {
			require.False(t, service.closed.Before(function.closed), "a service closes after every runner")
		}
	})
}

func TestCloseReportsEveryFunctionThatDoesNotStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		good := &slowRunner{}
		b := &EventsBridge{cfg: &config.Config{}, logger: quietLogger()}
		for _, runner := range []*slowRunner{{err: errors.New("still running")}, good, {panics: true}} {
			b.runners = append(b.runners, RunnerItem{Runner: runner, Config: functionConfig("f")})
		}

		err := b.Close()
		require.ErrorContains(t, err, "encountered 2 close errors")
		require.ErrorContains(t, err, "failed to close runner 0: still running")
		require.ErrorContains(t, err, "failed to close runner 2")
		require.False(t, good.closed.IsZero())
	})
}

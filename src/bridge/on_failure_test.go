package bridge

import (
	"context"
	"testing"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

// destCountingRunner counts Close calls and ignores processing.
type destCountingRunner struct{ closes int }

func (*destCountingRunner) Process(context.Context, *message.RunnerInput) error { return nil }
func (r *destCountingRunner) Close() error                                      { r.closes++; return nil }

// destCountingService counts Close calls on a key-value service.
type destCountingService struct {
	grantReaderService
	closes int
}

func (s *destCountingService) Close() error { s.closes++; return nil }

// stubRunnerPlugins makes loadRunnerPlugin return the given runners in call order.
func stubRunnerPlugins(t *testing.T, runners ...connectors.Runner) {
	t.Helper()
	previous := loadRunnerPlugin
	t.Cleanup(func() { loadRunnerPlugin = previous })
	loadRunnerPlugin = func(string, string, string, string, map[string]any) (connectors.Runner, error) {
		runner := runners[0]
		runners = runners[1:]
		return runner, nil
	}
}

func onFailureBridge(services map[string]connectors.Service, runners ...connectors.RunnerConfig) *EventsBridge {
	return &EventsBridge{
		cfg:      &config.Config{OnFailure: &config.OnFailureConfig{Runners: runners}},
		logger:   newTestLogger(),
		services: services,
	}
}

func TestInitializeOnFailureIndexesAfterMainAndAfterReplyRunners(t *testing.T) {
	stubRunnerPlugins(t, &grantTestRunner{})
	b := onFailureBridge(map[string]connectors.Service{"cache": &grantReaderService{}}, connectors.RunnerConfig{
		Type:     "test-runner",
		Services: map[string]connectors.RunnerServiceGrant{"store": {Ref: "missing", Operations: []string{"get"}}},
	})
	b.runners = make([]RunnerItem, 1)
	b.afterReplyRunners = make([]RunnerItem, 1)

	err := b.initializeOnFailure()
	require.EqualError(t, err, `runner 2 service "store" references unknown service "missing"`)
}

func TestInitializeOnFailureReportsUnsupportedGrantWithIndex(t *testing.T) {
	stubRunnerPlugins(t, &grantTestRunner{})
	b := onFailureBridge(map[string]connectors.Service{"cache": &grantReaderService{}}, connectors.RunnerConfig{
		Type:     "test-runner",
		Services: map[string]connectors.RunnerServiceGrant{"store": {Ref: "cache", Operations: []string{"set"}}},
	})
	b.runners = make([]RunnerItem, 2)

	require.EqualError(t, b.initializeOnFailure(), `runner 2 service "store" does not support operation "set"`)
}

func TestInitializeOnFailureGrantsServices(t *testing.T) {
	runner := &grantTestRunner{}
	stubRunnerPlugins(t, runner)
	b := onFailureBridge(map[string]connectors.Service{"cache": &grantReaderService{}}, connectors.RunnerConfig{
		Type:     "test-runner",
		Services: map[string]connectors.RunnerServiceGrant{"store": {Ref: "cache", Operations: []string{"get"}}},
	})

	require.NoError(t, b.initializeOnFailure())
	require.Len(t, b.onFailureRunners, 1)
	require.Same(t, runner, b.onFailureRunners[0].Runner)
	require.Equal(t, "test-runner", b.onFailureRunners[0].Config.Type)
	require.NotNil(t, runner.bindings["store"].KeyValue)
}

func TestInitializeOnFailureWithoutConfigCreatesNothing(t *testing.T) {
	b := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	require.NoError(t, b.initializeOnFailure())
	require.Empty(t, b.onFailureRunners)
}

func TestInitializeOnFailureRejectsPassRunner(t *testing.T) {
	b := onFailureBridge(nil, connectors.RunnerConfig{Type: "pass"})
	require.ErrorContains(t, b.initializeOnFailure(), "cannot use type pass")
	require.Empty(t, b.onFailureRunners)
}

func TestCloseClosesOnFailureRunnersAndServices(t *testing.T) {
	first, second := &destCountingRunner{}, &destCountingRunner{}
	service := &destCountingService{}
	b := &EventsBridge{
		cfg:      &config.Config{},
		logger:   newTestLogger(),
		services: map[string]connectors.Service{"cache": service},
		onFailureRunners: []RunnerItem{
			{Runner: first, Config: connectors.RunnerConfig{Type: "first"}},
			{Runner: second, Config: connectors.RunnerConfig{Type: "second"}},
		},
	}

	require.NoError(t, b.Close())
	require.Equal(t, 1, first.closes)
	require.Equal(t, 1, second.closes)
	require.Equal(t, 1, service.closes)
}

func TestCloseSkipsOnFailureRunnersWhileAfterReplyWorkersRun(t *testing.T) {
	runner := &destCountingRunner{}
	b := &EventsBridge{
		cfg:              &config.Config{},
		logger:           newTestLogger(),
		afterReplyDone:   make(chan struct{}),
		onFailureRunners: []RunnerItem{{Runner: runner, Config: connectors.RunnerConfig{Type: "dest"}}},
	}

	require.ErrorContains(t, b.Close(), "afterReply workers still running")
	require.Zero(t, runner.closes)
}

func TestValidateOnFailureReportsRunnerErrors(t *testing.T) {
	services := map[string]bool{"cache": true}
	err := validateOnFailure(&config.OnFailureConfig{Runners: []connectors.RunnerConfig{
		{Type: "pass"},
		{Type: "missing-plugin", IfExpr: "true"},
		{Type: "missing-plugin", Services: map[string]connectors.RunnerServiceGrant{"store": {Ref: "unknown"}}},
	}}, services)
	require.Error(t, err)
	for _, expected := range []string{
		"onFailure runner 0 cannot use type pass",
		"onFailure runner 1 cannot set ifExpr",
		"onFailure runner 2 (missing-plugin)",
		`onFailure runner 2 (missing-plugin) service "store" references unknown service "unknown"`,
	} {
		require.ErrorContains(t, err, expected)
	}
}

func TestValidateOnFailureRejectsRunnersBeforePluginLoad(t *testing.T) {
	err := validateOnFailure(&config.OnFailureConfig{Runners: []connectors.RunnerConfig{{Type: "http", OnError: "continue"}}}, nil)
	require.ErrorContains(t, err, "cannot set ifExpr, filterExpr, route, routines or onError")
}

func TestValidateAcceptsOnFailureRunner(t *testing.T) {
	if raceEnabled {
		t.Skip("bin/connectors plugins are built without -race, and plugin.Open rejects them in a race-built test binary")
	}
	useValidationPlugins(t)
	cfg := offlineConfig(t)
	cfg.OnFailure = &config.OnFailureConfig{Runners: []connectors.RunnerConfig{
		{Type: "http", Options: map[string]any{"url": "http://127.0.0.1:1"}},
	}}
	require.NoError(t, Validate(cfg))

	cfg.OnFailure.Runners = append(cfg.OnFailure.Runners, connectors.RunnerConfig{Type: "http", IfExpr: "true"})
	require.ErrorContains(t, Validate(cfg), "onFailure runner 1 cannot set ifExpr")
}

func TestValidateRejectsEmptyOnFailureRunners(t *testing.T) {
	useValidationPlugins(t)
	cfg := offlineConfig(t)
	cfg.OnFailure = &config.OnFailureConfig{}
	require.ErrorContains(t, Validate(cfg), "onFailure.runners must contain at least one runner")
}

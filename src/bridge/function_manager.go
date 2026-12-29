package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

const functionRunnerType = "function"

// openFunctionManager opens only the function plugin, which loads the build source. Tests replace it.
var openFunctionManager = func(cfg connectors.RunnerConfig) (connectors.FunctionManager, error) {
	path, err := connectorPath(cfg.Type)
	if err != nil {
		return nil, err
	}
	return utils.LoadPluginAndConfig[connectors.FunctionManager](
		path, connectors.NewFunctionManagerMethodName, connectors.NewRunnerConfigName, cfg.Options)
}

type namedManager struct {
	label   string
	manager connectors.FunctionManager
}

// RunFunctionManager manages the functions of the function runners in cfg, without running any
// pipeline, until ctx ends or a manager faults. The functions keep running when it returns.
func RunFunctionManager(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	if cfg == nil {
		return errors.New("config cannot be nil")
	}
	runners := functionRunners(cfg)
	if len(runners) == 0 {
		return errors.New("the configuration has no function runner to manage")
	}

	faults := make(chan error, 1)
	var managers []namedManager
	var failures []error
	for _, runner := range runners {
		manager, err := openFunctionManager(runner.config)
		if err != nil {
			failures = append(failures, componentError(runner.label, err))
			continue
		}
		manager.SetFaultHandler(func(err error) {
			select {
			case faults <- componentError(runner.label, err):
			default: // the first fault stops the process
			}
		})
		managers = append(managers, namedManager{runner.label, manager})
	}
	if len(failures) > 0 {
		return errors.Join(append(failures, closeManagers(managers))...)
	}

	logger.Info("managing functions", "functions", len(managers))
	select {
	case <-ctx.Done():
		return closeManagers(managers)
	case err := <-faults:
		return errors.Join(err, closeManagers(managers))
	}
}

// isFunctionRunner compares without regard to case, like the names of plugins.
func isFunctionRunner(cfg connectors.RunnerConfig) bool {
	return strings.EqualFold(cfg.Type, functionRunnerType)
}

// functionRunners returns the function runners of every pipeline.
func functionRunners(cfg *config.Config) []labeledRunner {
	var result []labeledRunner
	for _, pipeline := range cfg.ResolvePipelines() {
		runners, afterReply, onFailure := pipelineRunners(pipeline.Config)
		for _, runner := range slices.Concat(runners, afterReply, onFailure) {
			if !isFunctionRunner(runner.config) {
				continue
			}
			if pipeline.Name != "" {
				runner.label = fmt.Sprintf("pipeline %q: %s", pipeline.Name, runner.label)
			}
			result = append(result, runner)
		}
	}
	return result
}

// closeManagers closes all managers at once, because each one can take a while.
func closeManagers(managers []namedManager) error {
	failures := make([]error, len(managers))
	var wg sync.WaitGroup
	for i, named := range managers {
		wg.Go(func() { failures[i] = componentError(named.label, named.manager.Close()) })
	}
	wg.Wait()
	return errors.Join(failures...)
}

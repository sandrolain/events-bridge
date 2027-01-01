package bridge

import (
	"errors"
	"fmt"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

// checkHold refuses the configurations where retry.maxElapsed cannot work. Startup and --validate
// both use it. It loads plugins only when a runner of the main stage sets the option.
func checkHold(cfg *config.Config) error {
	runners, afterReply, onFailure := pipelineRunners(cfg)
	var errs []error
	for _, runner := range runners {
		if runner.config.Retry.MaxElapsed < 0 {
			errs = append(errs, holdError(runner.label, errors.New("cannot be negative")))
		}
	}
	for _, runner := range append(afterReply, onFailure...) {
		if runner.config.Retry.MaxElapsed != 0 {
			errs = append(errs, holdError(runner.label, errors.New("not available here, the stage has its own timeout")))
		}
	}
	if !holdsEvents(cfg.Runners) {
		return errors.Join(errs...)
	}
	if cfg.Source.Type != internalSourceType {
		errs = append(errs, holdError("source ("+cfg.Source.Type+")",
			checkPluginHold[connectors.Source](cfg.Source.Type, connectors.NewSourceMethodName, connectors.NewSourceConfigName, cfg.Source.Options)))
	}
	for _, runner := range runners {
		if runner.config.Retry.MaxElapsed > 0 && runner.config.Type != passRunnerType && runner.config.Type != emitRunnerType {
			errs = append(errs, holdError(runner.label,
				checkPluginHold[connectors.Runner](runner.config.Type, connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, runner.config.Options)))
		}
	}
	return errors.Join(errs...)
}

func holdError(label string, err error) error {
	return componentError(label+" retry.maxElapsed", err)
}

// checkPluginHold asks the configuration of a plugin. Errors in loading it are reported elsewhere.
func checkPluginHold[R any](connectorType, method, configMethod string, options map[string]any) error {
	path, err := connectorPath(connectorType)
	if err != nil {
		return nil
	}
	parsed, _, err := utils.LoadPluginConfig[R](path, method, configMethod, options)
	if err != nil {
		return nil
	}
	if checker, ok := parsed.(connectors.HoldChecker); ok {
		return checker.CheckHold()
	}
	return nil
}

// checkHoldSupport covers the sources whose configuration does not implement HoldChecker.
func (b *EventsBridge) checkHoldSupport() error {
	if holdsEvents(b.cfg.Runners) && b.settlementCapabilitiesKnown && b.settlementCapabilities.Reply {
		return fmt.Errorf("source (%s) retry.maxElapsed: %w", b.cfg.Source.Type, connectors.ErrCallerWaiting)
	}
	return nil
}

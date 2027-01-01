package bridge

import (
	"fmt"
	"slices"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

// Warnings reports risky settings in configurations that have already passed validation.
func Warnings(cfg *config.Config) []string {
	if cfg == nil {
		return nil
	}
	var warnings []string
	for _, pipeline := range cfg.ResolvePipelines() {
		prefix := ""
		if pipeline.Name != "" {
			prefix = fmt.Sprintf("pipeline %q: ", pipeline.Name)
		}
		warnings = append(warnings, pipelineWarnings(pipeline.Config, cfg.Broker, prefix)...)
	}
	return warnings
}

func pipelineWarnings(cfg *config.Config, broker *config.BrokerConfig, prefix string) []string {
	var warnings []string
	runners, afterReply, onFailure := pipelineRunners(cfg)
	runners = withoutPass(runners)
	if warning := lostFailureWarning(cfg, runners, onFailure); warning != "" {
		warnings = append(warnings, prefix+warning)
	}
	if warning := continueWarning(runners); warning != "" {
		warnings = append(warnings, prefix+warning)
	}
	for _, stage := range [][]labeledRunner{runners, afterReply, onFailure} {
		for _, runner := range stage {
			if warning := emitDelayWarning(broker, runner); warning != "" {
				warnings = append(warnings, prefix+warning)
			}
		}
	}
	return warnings
}

// withoutPass removes the runners that do nothing and so cannot fail.
func withoutPass(runners []labeledRunner) []labeledRunner {
	return slices.DeleteFunc(runners, func(runner labeledRunner) bool { return runner.config.Type == passRunnerType })
}

// lostFailureWarning covers a source that cannot deliver an event again. An emit runner in first
// place stores the event before anything else can fail.
func lostFailureWarning(cfg *config.Config, runners, onFailure []labeledRunner) string {
	if len(runners) == 0 || len(onFailure) > 0 || runners[0].config.Type == emitRunnerType {
		return ""
	}
	capabilities, known := sourceSettlementCapabilities(cfg.Source)
	if !known || capabilities.Ack || capabilities.Nak {
		return ""
	}
	return fmt.Sprintf("source (%s) cannot deliver an event again, so an event that fails is lost. Configure onFailure, or store the event first with an emit runner.", cfg.Source.Type)
}

// sourceSettlementCapabilities asks the configuration of the source, without constructing it.
func sourceSettlementCapabilities(source connectors.SourceConfig) (connectors.SettlementCapabilities, bool) {
	if source.Type == internalSourceType {
		return connectors.SettlementCapabilities{}, false
	}
	path, err := connectorPath(source.Type)
	if err != nil {
		return connectors.SettlementCapabilities{}, false
	}
	parsed, _, err := utils.LoadPluginConfig[connectors.Source](path, connectors.NewSourceMethodName, connectors.NewSourceConfigName, source.Options)
	if err != nil {
		return connectors.SettlementCapabilities{}, false
	}
	provider, ok := parsed.(connectors.SettlementCapabilitiesProvider)
	if !ok {
		return connectors.SettlementCapabilities{}, false
	}
	return provider.SettlementCapabilities(), true
}

func continueWarning(runners []labeledRunner) string {
	if len(runners) == 0 {
		return ""
	}
	last := runners[len(runners)-1]
	if last.config.OnError != onErrorContinue {
		return ""
	}
	return last.label + " is the last runner and has onError: continue, so an event that it fails to process is acknowledged as successful and does not reach onFailure. Remove onError if every event matters."
}

// emitDelayWarning covers delayed events that fill the queue, because they count towards maxPending.
func emitDelayWarning(broker *config.BrokerConfig, runner labeledRunner) string {
	if broker == nil || broker.MaxPending <= 0 || runner.config.Type != emitRunnerType {
		return ""
	}
	options, err := config.ParseEmitOptions(runner.config.Options)
	if err != nil || options.Delay <= 0 || options.Delay/time.Duration(broker.MaxPending) <= time.Minute {
		return ""
	}
	return fmt.Sprintf("%s has a delay of %s and broker.maxPending is %d, so the queue is full with less than one event per minute. Increase broker.maxPending or reduce delay.", runner.label, options.Delay, broker.MaxPending)
}

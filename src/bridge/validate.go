package bridge

import (
	"errors"
	"fmt"

	"github.com/go-playground/validator/v10"
	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/utils"
)

// Validate checks configuration and plugin options without constructing components.
func Validate(cfg *config.Config) error {
	if cfg == nil {
		return errors.New("config cannot be nil")
	}

	services := make(map[string]bool, len(cfg.Services))
	var errs []error
	for _, service := range cfg.Services {
		label := fmt.Sprintf("service %q (%s)", service.Name, service.Type)
		if services[service.Name] {
			errs = append(errs, fmt.Errorf("duplicate service name %q", service.Name))
		}
		services[service.Name] = true
		errs = append(errs, validatePlugin[connectors.Service](label, connectors.NestedPlugin{
			Type: service.Type, Options: service.Options, Method: connectors.NewServiceMethodName, ConfigMethod: connectors.NewServiceConfigName,
		}))
	}
	for _, pipeline := range cfg.ResolvePipelines() {
		err := validatePipeline(pipeline.Config, services)
		if pipeline.Name != "" {
			err = componentError(fmt.Sprintf("pipeline %q", pipeline.Name), err)
		}
		errs = append(errs, err)
	}
	errs = append(errs,
		componentError("telemetry.metrics", telemetry.ValidateMetricsConfig(cfg.Telemetry.Metrics)),
		componentError("telemetry.traces", telemetry.ValidateTracesConfig(cfg.Telemetry.Traces)),
		componentError("dashboard", config.ValidateDashboardConfig(cfg.Dashboard)),
	)
	return errors.Join(errs...)
}

// validatePipeline checks the source and runner stages of one pipeline.
func validatePipeline(cfg *config.Config, services map[string]bool) error {
	var errs []error
	errs = append(errs, componentError("source", validator.New().Struct(cfg.Source)))
	if cfg.Source.Type == internalSourceType {
		_, err := config.ParseInternalOptions(cfg.Source.Options)
		errs = append(errs, componentError("source (internal)", err))
	} else {
		errs = append(errs, validatePlugin[connectors.Source]("source ("+cfg.Source.Type+")", connectors.NestedPlugin{
			Type: cfg.Source.Type, Options: cfg.Source.Options, Method: connectors.NewSourceMethodName, ConfigMethod: connectors.NewSourceConfigName,
		}))
		errs = append(errs, checkSourceReply(cfg.Source))
	}

	_, _, err := newRouteMatcher(cfg.Runners)
	errs = append(errs, componentError("runner routes", err))
	runners, _, _ := pipelineRunners(cfg)
	errs = append(errs, checkHold(cfg))
	for _, runner := range runners {
		errs = append(errs, validateRunner(runner.label, runner.config, services))
	}
	if cfg.AfterReply != nil {
		errs = append(errs, validateAfterReply(cfg.AfterReply, services))
	}
	if cfg.OnFailure != nil {
		errs = append(errs, validateOnFailure(cfg.OnFailure, services))
	}
	return errors.Join(errs...)
}

// labeledRunner is a configured runner and the name that its errors use.
type labeledRunner struct {
	label  string
	config connectors.RunnerConfig
}

// pipelineRunners returns every configured runner of one pipeline, by stage.
func pipelineRunners(cfg *config.Config) (runners, afterReply, onFailure []labeledRunner) {
	label := func(stage string, configs []connectors.RunnerConfig) []labeledRunner {
		result := make([]labeledRunner, len(configs))
		for i, runner := range configs {
			result[i] = labeledRunner{fmt.Sprintf("%s %d (%s)", stage, i, runner.Type), runner}
		}
		return result
	}
	runners = label("runner", cfg.Runners)
	if cfg.AfterReply != nil {
		afterReply = label("afterReply runner", cfg.AfterReply.Runners)
	}
	if cfg.OnFailure != nil {
		onFailure = label("onFailure runner", cfg.OnFailure.Runners)
	}
	return runners, afterReply, onFailure
}

func validateAfterReply(cfg *config.AfterReplyConfig, services map[string]bool) error {
	_, runners, _ := pipelineRunners(&config.Config{AfterReply: cfg})
	var errs []error
	if cfg.Workers < 0 || cfg.QueueSize < 0 || cfg.Timeout < 0 || cfg.DrainTimeout < 0 {
		errs = append(errs, errors.New("afterReply values cannot be negative"))
	}
	for _, labeled := range runners {
		label, runner := labeled.label, labeled.config
		if runner.Route != nil || runner.Routines != 0 {
			errs = append(errs, fmt.Errorf("%s cannot set route or routines", label))
		}
		errs = append(errs, componentError(label, validator.New().Struct(runner)))
		errs = append(errs, validateRunner(label, runner, services))
	}
	return errors.Join(errs...)
}

func validateOnFailure(cfg *config.OnFailureConfig, services map[string]bool) error {
	_, _, runners := pipelineRunners(&config.Config{OnFailure: cfg})
	errs := []error{cfg.Validate()}
	for _, runner := range runners {
		errs = append(errs, validateRunner(runner.label, runner.config, services))
	}
	return errors.Join(errs...)
}

func validateRunner(label string, cfg connectors.RunnerConfig, services map[string]bool) error {
	var errs []error
	_, err := expreval.NewExprEvaluator(cfg.IfExpr)
	errs = append(errs, componentError(label+" ifExpr", err))
	_, err = expreval.NewExprEvaluator(cfg.FilterExpr)
	errs = append(errs, componentError(label+" filterExpr", err))
	if cfg.Type == passRunnerType {
		return errors.Join(errs...)
	}
	if cfg.Type == emitRunnerType {
		_, err := config.ParseEmitOptions(cfg.Options)
		errs = append(errs, componentError(label, err))
		return errors.Join(errs...)
	}
	errs = append(errs, validatePlugin[connectors.Runner](label, connectors.NestedPlugin{
		Type: cfg.Type, Options: cfg.Options, Method: connectors.NewRunnerMethodName, ConfigMethod: connectors.NewRunnerConfigName,
	}))
	for alias, grant := range cfg.Services {
		grantLabel := fmt.Sprintf("%s service %q", label, alias)
		if !services[grant.Ref] {
			errs = append(errs, fmt.Errorf("%s references unknown service %q", grantLabel, grant.Ref))
		}
	}
	return errors.Join(errs...)
}

func validatePlugin[R any](label string, spec connectors.NestedPlugin) error {
	path, err := connectorPath(spec.Type)
	if err != nil {
		return componentError(label, err)
	}
	parsed, _, err := utils.LoadPluginConfig[R](path, spec.Method, spec.ConfigMethod, spec.Options)
	if err != nil {
		return componentError(label, err)
	}
	provider, ok := parsed.(connectors.NestedPluginProvider)
	if !ok {
		return nil
	}
	var errs []error
	for _, nested := range provider.NestedPlugins() {
		nestedLabel := fmt.Sprintf("%s %s (%s)", label, nested.Name, nested.Type)
		errs = append(errs, validateNestedPlugin(nestedLabel, nested))
	}
	return errors.Join(errs...)
}

func validateNestedPlugin(label string, spec connectors.NestedPlugin) error {
	switch spec.Method {
	case connectors.NewBuildSourceMethodName:
		return validatePlugin[connectors.BuildSource](label, spec)
	case connectors.NewSourceMethodName:
		return validatePlugin[connectors.Source](label, spec)
	case connectors.NewRunnerMethodName:
		return validatePlugin[connectors.Runner](label, spec)
	case connectors.NewServiceMethodName:
		return validatePlugin[connectors.Service](label, spec)
	default:
		return fmt.Errorf("%s: unsupported nested plugin constructor %q", label, spec.Method)
	}
}

func componentError(label string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", label, err)
}

package config

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
)

var pipelineNamePattern = regexp.MustCompile(`^[a-z0-9_-]+$`)

// ResolvePipelines returns standalone configurations with shared service settings.
func (c *Config) ResolvePipelines() []ResolvedPipeline {
	if c == nil {
		return nil
	}
	base := restartSettings(c.Restart)
	if len(c.Pipelines) == 0 {
		return []ResolvedPipeline{{Name: "", Restart: base, Config: c}}
	}

	resolved := make([]ResolvedPipeline, 0, len(c.Pipelines))
	for i := range c.Pipelines {
		p := &c.Pipelines[i]
		pipelineRestart := mergeRestart(base, p.Restart)
		resolved = append(resolved, ResolvedPipeline{
			Name: p.Name, Restart: pipelineRestart,
			Config: &Config{
				Source: p.Source, Runners: p.Runners, AfterReply: p.AfterReply,
				OnFailure: p.OnFailure, Deduplication: p.Deduplication, Workspace: p.Workspace,
				Services: c.Services, Telemetry: c.Telemetry, Dashboard: c.Dashboard,
			},
		})
	}
	return resolved
}

func restartSettings(c *RestartConfig) RestartSettings {
	settings := RestartSettings{MaxRestarts: 5, Window: 10 * time.Minute, InitialDelay: time.Second, MaxDelay: 30 * time.Second}
	return mergeRestart(settings, c)
}

func mergeRestart(base RestartSettings, override *RestartConfig) RestartSettings {
	if override == nil {
		return base
	}
	if override.MaxRestarts != nil {
		base.MaxRestarts = *override.MaxRestarts
	}
	if override.Window != 0 {
		base.Window = override.Window
	}
	if override.InitialDelay != 0 {
		base.InitialDelay = override.InitialDelay
	}
	if override.MaxDelay != 0 {
		base.MaxDelay = override.MaxDelay
	}
	return base
}

func validatePipelineConfig(cfg *Config) error {
	if err := validateRestart(cfg.Restart); err != nil {
		return fmt.Errorf("restart: %w", err)
	}
	if settings := restartSettings(cfg.Restart); settings.MaxDelay < settings.InitialDelay {
		return fmt.Errorf("restart.maxDelay cannot be less than initialDelay")
	}
	if len(cfg.Pipelines) == 0 {
		return nil
	}
	if cfg.Source.Type != "" || cfg.Runners != nil || cfg.AfterReply != nil || cfg.OnFailure != nil || cfg.Deduplication != nil || cfg.Workspace != nil {
		return fmt.Errorf("pipelines cannot be combined with top-level source, runners, afterReply, onFailure, deduplication or workspace")
	}
	seen := make(map[string]bool, len(cfg.Pipelines))
	validate := validator.New()
	for i := range cfg.Pipelines {
		p := &cfg.Pipelines[i]
		context := fmt.Sprintf("pipeline %q", p.Name)
		if p.Name == "" {
			context = fmt.Sprintf("pipeline at index %d", i)
			return fmt.Errorf("%s: name is required", context)
		}
		if !pipelineNamePattern.MatchString(p.Name) {
			return fmt.Errorf("%s: name must match ^[a-z0-9_-]+$", context)
		}
		if seen[p.Name] {
			return fmt.Errorf("%s: name is duplicated", context)
		}
		seen[p.Name] = true
		if err := validate.Struct(p); err != nil {
			return fmt.Errorf("%s: %w", context, err)
		}
		if err := validate.Var(p.Source.Type, "required"); err != nil {
			return fmt.Errorf("%s: source: %w", context, err)
		}
		pipeline := &Config{Source: p.Source, Runners: p.Runners, AfterReply: p.AfterReply, OnFailure: p.OnFailure, Deduplication: p.Deduplication, Workspace: p.Workspace}
		if err := normalizePipelineSections(pipeline); err != nil {
			return fmt.Errorf("%s: %w", context, err)
		}
		p.AfterReply, p.OnFailure, p.Deduplication = pipeline.AfterReply, pipeline.OnFailure, pipeline.Deduplication
		if err := validateRestart(p.Restart); err != nil {
			return fmt.Errorf("%s: %w", context, err)
		}
		settings := mergeRestart(restartSettings(cfg.Restart), p.Restart)
		if settings.MaxDelay < settings.InitialDelay {
			return fmt.Errorf("%s: restart.maxDelay cannot be less than initialDelay", context)
		}
	}
	return nil
}

func validateRestart(c *RestartConfig) error {
	if c == nil {
		return nil
	}
	if c.MaxRestarts != nil && *c.MaxRestarts < 0 {
		return fmt.Errorf("restart.maxRestarts cannot be negative")
	}
	if c.Window < 0 || c.InitialDelay < 0 || c.MaxDelay < 0 {
		return fmt.Errorf("restart durations cannot be negative")
	}
	if c.InitialDelay != 0 && c.MaxDelay != 0 && c.MaxDelay < c.InitialDelay {
		return fmt.Errorf("restart.maxDelay cannot be less than initialDelay")
	}
	return nil
}

// forEachRawPipelineSection calls check for the named section of every raw pipeline
// entry, matching keys without regard to case, as the decoder does.
func forEachRawPipelineSection(value any, section string, check func(any) error) error {
	pipelines, ok := value.([]any)
	if !ok {
		return nil
	}
	for i, item := range pipelines {
		pipeline, ok := item.(map[string]any)
		if !ok {
			continue
		}
		for field, content := range pipeline {
			if !strings.EqualFold(field, section) {
				continue
			}
			if err := check(content); err != nil {
				return fmt.Errorf("%s: %w", pipelineNameForError(pipeline, i), err)
			}
		}
	}
	return nil
}

func pipelineNameForError(pipeline map[string]any, index int) string {
	for key, value := range pipeline {
		if name, ok := value.(string); ok && name != "" && strings.EqualFold(key, "name") {
			return fmt.Sprintf("pipeline %q", name)
		}
	}
	return fmt.Sprintf("pipeline at index %d", index)
}

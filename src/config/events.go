package config

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

var eventTopicPattern = regexp.MustCompile(`^[a-z0-9._-]+$`)

type EmitOptions struct {
	Topic     string        `mapstructure:"topic" validate:"required"`
	EventType string        `mapstructure:"eventType"`
	Metadata  []string      `mapstructure:"metadata"`
	Timeout   time.Duration `mapstructure:"timeout" default:"5s" validate:"gte=0"`
	Delay     time.Duration `mapstructure:"delay" validate:"gte=0"`
	TTL       time.Duration `mapstructure:"ttl" validate:"gte=0"`
}

type InternalOptions struct {
	Topic         string        `mapstructure:"topic" validate:"required"`
	MaxDeliveries int           `mapstructure:"maxDeliveries" default:"5" validate:"gte=1"`
	RetryDelay    time.Duration `mapstructure:"retryDelay" default:"1s" validate:"gt=0"`
	MaxRetryDelay time.Duration `mapstructure:"maxRetryDelay" default:"1m" validate:"gt=0"`
}

// ParseEmitOptions decodes and validates emit runner options.
func ParseEmitOptions(options map[string]any) (*EmitOptions, error) {
	parsed := new(EmitOptions)
	if err := utils.ParseConfig(options, parsed); err != nil {
		return nil, err
	}
	if !eventTopicPattern.MatchString(parsed.Topic) {
		return nil, fmt.Errorf("topic must match ^[a-z0-9._-]+$")
	}
	if parsed.EventType == "" {
		parsed.EventType = parsed.Topic
	}
	return parsed, nil
}

// ParseInternalOptions decodes and validates internal source options.
func ParseInternalOptions(options map[string]any) (*InternalOptions, error) {
	parsed := new(InternalOptions)
	if err := utils.ParseConfig(options, parsed); err != nil {
		return nil, err
	}
	if !eventTopicPattern.MatchString(parsed.Topic) {
		return nil, fmt.Errorf("topic must match ^[a-z0-9._-]+$")
	}
	if parsed.MaxRetryDelay < parsed.RetryDelay {
		return nil, fmt.Errorf("maxRetryDelay cannot be less than retryDelay")
	}
	return parsed, nil
}

func validateRawBrokerShape(raw map[string]any) error {
	for key, value := range raw {
		if !strings.EqualFold(key, "broker") {
			continue
		}
		if _, ok := value.(map[string]any); !ok {
			return fmt.Errorf("broker must be a non-empty mapping")
		}
	}
	return nil
}

func normalizeBroker(broker *BrokerConfig) error {
	if broker == nil {
		return nil
	}
	if err := validator.New().Struct(broker); err != nil {
		return fmt.Errorf("broker: %w", err)
	}
	if broker.SyncInterval == nil {
		value := 200 * time.Millisecond
		broker.SyncInterval = &value
	} else if *broker.SyncInterval < 0 {
		return fmt.Errorf("broker.syncInterval cannot be negative")
	}
	if broker.MaxPending < 0 {
		return fmt.Errorf("broker.maxPending cannot be negative")
	}
	if broker.MaxPending == 0 {
		broker.MaxPending = 10000
	}
	return nil
}

func validateEventTopology(cfg *Config) error {
	if cfg == nil {
		return nil
	}
	if len(cfg.Pipelines) == 0 {
		if usesEventComponents(cfg) {
			return fmt.Errorf("emit and internal event components require pipelines")
		}
		return nil
	}
	producers := map[string][]string{}
	consumers := map[string][]string{}
	usesEvents := false
	for i := range cfg.Pipelines {
		if err := collectPipelineEvents(&cfg.Pipelines[i], producers, consumers, &usesEvents); err != nil {
			return err
		}
	}
	if usesEvents && cfg.Broker == nil {
		return fmt.Errorf("event pipelines require broker")
	}
	graph, err := eventGraph(producers, consumers)
	if err != nil {
		return err
	}
	if cycle := findPipelineCycle(graph); len(cycle) > 0 {
		return fmt.Errorf("pipeline %q creates event cycle on topic %q", cycle[0], cycle[1])
	}
	return nil
}

func usesEventComponents(cfg *Config) bool {
	return cfg.Source.Type == "internal" || hasEmitRunner(cfg.Runners) ||
		cfg.AfterReply != nil && hasEmitRunner(cfg.AfterReply.Runners) ||
		cfg.OnFailure != nil && hasEmitRunner(cfg.OnFailure.Runners)
}

// collectPipelineEvents records the topics one pipeline produces and consumes.
func collectPipelineEvents(pipeline *PipelineConfig, producers, consumers map[string][]string, usesEvents *bool) error {
	name := pipeline.Name
	if pipeline.Source.Type == "internal" {
		*usesEvents = true
		options, err := ParseInternalOptions(pipeline.Source.Options)
		if err != nil {
			return fmt.Errorf("pipeline %q internal source: %w", name, err)
		}
		consumers[options.Topic] = append(consumers[options.Topic], name)
	}
	stages := [][]connectors.RunnerConfig{pipeline.Runners}
	if pipeline.AfterReply != nil {
		stages = append(stages, pipeline.AfterReply.Runners)
	}
	if pipeline.OnFailure != nil {
		stages = append(stages, pipeline.OnFailure.Runners)
	}
	for _, runners := range stages {
		if err := collectEmitRunners(name, runners, producers, usesEvents); err != nil {
			return err
		}
	}
	return nil
}

// eventGraph links producers to consumers and requires both ends of every topic.
func eventGraph(producers, consumers map[string][]string) (map[string]map[string]string, error) {
	graph := map[string]map[string]string{}
	for topic, names := range producers {
		if len(consumers[topic]) == 0 {
			return nil, fmt.Errorf("pipeline %q produces topic %q with no consumer", names[0], topic)
		}
		for _, producer := range names {
			if graph[producer] == nil {
				graph[producer] = map[string]string{}
			}
			for _, consumer := range consumers[topic] {
				graph[producer][consumer] = topic
			}
		}
	}
	for topic, names := range consumers {
		if len(producers[topic]) == 0 {
			return nil, fmt.Errorf("pipeline %q consumes topic %q with no producer", names[0], topic)
		}
	}
	return graph, nil
}

func hasEmitRunner(runners []connectors.RunnerConfig) bool {
	for _, runner := range runners {
		if runner.Type == "emit" {
			return true
		}
	}
	return false
}

func collectEmitRunners(name string, runners []connectors.RunnerConfig, producers map[string][]string, usesEvents *bool) error {
	for _, runner := range runners {
		if runner.Type != "emit" {
			continue
		}
		*usesEvents = true
		if runner.Services != nil {
			return fmt.Errorf("pipeline %q emit runner does not support services", name)
		}
		options, err := ParseEmitOptions(runner.Options)
		if err != nil {
			return fmt.Errorf("pipeline %q emit runner: %w", name, err)
		}
		producers[options.Topic] = append(producers[options.Topic], name)
	}
	return nil
}

func findPipelineCycle(graph map[string]map[string]string) []string {
	state := make(map[string]uint8, len(graph))
	var visit func(string) []string
	visit = func(node string) []string {
		state[node] = 1
		for next := range graph[node] {
			if state[next] == 1 {
				return []string{node, graph[node][next]}
			}
			if state[next] == 0 {
				if cycle := visit(next); len(cycle) > 0 {
					return cycle
				}
			}
		}
		state[node] = 2
		return nil
	}
	for node := range graph {
		if state[node] == 0 {
			if cycle := visit(node); len(cycle) > 0 {
				return cycle
			}
		}
	}
	return nil
}

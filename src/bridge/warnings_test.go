package bridge

import (
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/stretchr/testify/require"
)

func warningConfig(source string, runners ...connectors.RunnerConfig) *config.Config {
	return &config.Config{Source: connectors.SourceConfig{Type: source, Options: map[string]any{"command": "echo"}}, Runners: runners}
}

func TestWarningsLostFailure(t *testing.T) {
	useValidationPlugins(t)
	emptyOnFailure := &config.OnFailureConfig{}
	tests := []struct {
		name string
		cfg  *config.Config
		want string
	}{
		{"lost event", warningConfig("cli", connectors.RunnerConfig{Type: "worker"}), "source (cli) cannot deliver an event again"},
		{"onFailure configured", func() *config.Config {
			c := warningConfig("cli", connectors.RunnerConfig{Type: "worker"})
			c.OnFailure = &config.OnFailureConfig{Runners: []connectors.RunnerConfig{{Type: "worker"}}}
			return c
		}(), ""},
		{"empty onFailure", func() *config.Config {
			c := warningConfig("cli", connectors.RunnerConfig{Type: "worker"})
			c.OnFailure = emptyOnFailure
			return c
		}(), "source (cli) cannot deliver an event again"},
		{"emit first", warningConfig("cli", connectors.RunnerConfig{Type: "emit"}, connectors.RunnerConfig{Type: "worker"}), ""},
		{"pass first", warningConfig("cli", connectors.RunnerConfig{Type: "pass"}, connectors.RunnerConfig{Type: "worker"}), "source (cli) cannot deliver an event again"},
		{"pass after", warningConfig("cli", connectors.RunnerConfig{Type: "worker"}, connectors.RunnerConfig{Type: "pass"}), "source (cli) cannot deliver an event again"},
		{"capability with ACK", warningConfig("kafka", connectors.RunnerConfig{Type: "worker"}), ""},
		{"plugin missing", warningConfig("missing-warning-source", connectors.RunnerConfig{Type: "worker"}), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			warnings := Warnings(tt.cfg)
			if tt.want == "" {
				require.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			require.Contains(t, warnings[0], tt.want)
		})
	}
}

func TestWarningsContinue(t *testing.T) {
	for _, tt := range []struct {
		name    string
		runners []connectors.RunnerConfig
		want    bool
	}{
		{"last runner continues", []connectors.RunnerConfig{{Type: "worker", OnError: "continue"}}, true},
		{"intermediate continues", []connectors.RunnerConfig{{Type: "worker", OnError: "continue"}, {Type: "worker"}}, false},
		{"passes after continuing runner", []connectors.RunnerConfig{{Type: "worker", OnError: "continue"}, {Type: "pass"}}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			warnings := Warnings(warningConfig("missing-warning-source", tt.runners...))
			got := len(warnings) == 1 && strings.Contains(warnings[0], "onError: continue")
			require.Equal(t, tt.want, got, warnings)
		})
	}
}

func TestWarningsEmitDelayAcrossStages(t *testing.T) {
	makeEmit := func(delay time.Duration) connectors.RunnerConfig {
		return connectors.RunnerConfig{Type: "emit", Options: map[string]any{"topic": "events", "delay": delay}}
	}
	cfg := warningConfig("missing-warning-source", makeEmit(1001*time.Minute))
	cfg.Broker = &config.BrokerConfig{MaxPending: 1000}
	cfg.AfterReply = &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{makeEmit(1001 * time.Minute)}}
	cfg.OnFailure = &config.OnFailureConfig{Runners: []connectors.RunnerConfig{makeEmit(1001 * time.Minute)}}
	warnings := Warnings(cfg)
	require.Len(t, warnings, 3)
	require.Contains(t, warnings[0], "runner 0 (emit)")
	require.Contains(t, warnings[1], "afterReply runner 0 (emit)")
	require.Contains(t, warnings[2], "onFailure runner 0 (emit)")

	boundary := warningConfig("missing-warning-source", makeEmit(1000*time.Minute))
	boundary.Broker = &config.BrokerConfig{MaxPending: 1000}
	require.Empty(t, Warnings(boundary), "exactly one minute per pending event must not warn")

	cfg.Broker = nil
	require.Empty(t, Warnings(cfg), "broker absence must skip emit delay warnings")
}

func TestWarningsPipelinePrefixAndNil(t *testing.T) {
	require.Nil(t, Warnings(nil))
	withoutName := warningConfig("missing-warning-source", connectors.RunnerConfig{Type: "worker", OnError: "continue"})
	require.NotContains(t, Warnings(withoutName)[0], "pipeline ")
	withName := &config.Config{Pipelines: []config.PipelineConfig{{Name: "orders", Source: withoutName.Source, Runners: withoutName.Runners}}}
	require.Contains(t, Warnings(withName)[0], `pipeline "orders": `)
}

func TestWarningsUseConfigurationSettlementProvider(t *testing.T) {
	useValidationPlugins(t)
	for _, tt := range []struct {
		name   string
		source connectors.SourceConfig
		want   bool
	}{
		{"cli has no settlement", connectors.SourceConfig{Type: "cli", Options: map[string]any{"command": "echo"}}, true},
		{"kafka group ACK", connectors.SourceConfig{Type: "kafka", Options: map[string]any{"brokers": []any{"localhost:9092"}, "topic": "events", "partitions": 1, "replicationFactor": 1, "groupId": "workers"}}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{Source: tt.source, Runners: []connectors.RunnerConfig{{Type: "worker"}}}
			got := len(Warnings(cfg)) > 0
			require.Equal(t, tt.want, got)
		})
	}
}

func TestWarningsEmitDelayThresholdDoesNotOverflow(t *testing.T) {
	max := int(^uint(0) >> 1)
	cfg := warningConfig("missing-warning-source", connectors.RunnerConfig{Type: "emit", Options: map[string]any{"topic": "events", "delay": time.Duration(1<<63 - 1)}})
	cfg.Broker = &config.BrokerConfig{MaxPending: max}
	require.Empty(t, Warnings(cfg))
}

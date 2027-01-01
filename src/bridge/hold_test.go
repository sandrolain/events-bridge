package bridge

import (
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/stretchr/testify/require"
)

func TestCheckHold(t *testing.T) {
	useValidationPlugins(t)
	tests := []struct {
		name    string
		cfg     *config.Config
		wantErr string
	}{
		{
			name: "internal source and emit runner",
			cfg:  &config.Config{Source: connectors.SourceConfig{Type: "internal"}, Runners: []connectors.RunnerConfig{{Type: "emit", Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}}},
		},
		{
			name: "HTTP runner with retry status codes",
			cfg:  &config.Config{Source: connectors.SourceConfig{Type: "internal"}, Runners: []connectors.RunnerConfig{{Type: "http", Options: map[string]any{"url": "http://127.0.0.1", "retryStatusCodes": []any{"500-599"}}, Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}}},
		},
		{
			name: "runner without max elapsed does not load configs",
			cfg:  &config.Config{Source: connectors.SourceConfig{Type: "missing"}, Runners: []connectors.RunnerConfig{{Type: "missing"}}},
		},
		{
			name:    "HTTP source caller waits",
			cfg:     &config.Config{Source: connectors.SourceConfig{Type: "http", Options: map[string]any{"address": "127.0.0.1:8080"}}, Runners: []connectors.RunnerConfig{{Type: "emit", Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}}},
			wantErr: "source (http) retry.maxElapsed: a caller waits for the result of each event",
		},
		{
			name:    "HTTP runner requires retry status codes",
			cfg:     &config.Config{Source: connectors.SourceConfig{Type: "internal"}, Runners: []connectors.RunnerConfig{{Type: "http", Options: map[string]any{"url": "http://127.0.0.1"}, Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}}},
			wantErr: "runner 0 (http) retry.maxElapsed: retryStatusCodes is required",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkHold(tt.cfg)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// Startup and --validate must refuse the same configurations.
func TestMaxElapsedRefusedAtStartupAndValidation(t *testing.T) {
	runner := func(elapsed time.Duration) []connectors.RunnerConfig {
		return []connectors.RunnerConfig{{Type: "emit", Options: map[string]any{"topic": "t"}, Retry: connectors.RunnerRetryConfig{MaxElapsed: elapsed}}}
	}
	for _, tt := range []struct {
		name string
		cfg  config.Config
		want string
	}{
		{"negative", config.Config{Runners: runner(-time.Second)}, "runner 0 (emit) retry.maxElapsed"},
		{"afterReply", config.Config{AfterReply: &config.AfterReplyConfig{Runners: runner(time.Second)}}, "afterReply runner 0 (emit) retry.maxElapsed"},
		{"onFailure", config.Config{OnFailure: &config.OnFailureConfig{Runners: runner(time.Second)}}, "onFailure runner 0 (emit) retry.maxElapsed"},
		{"onFailure negative", config.Config{OnFailure: &config.OnFailureConfig{Runners: runner(-time.Second)}}, "onFailure runner 0 (emit) retry.maxElapsed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.cfg.Source = connectors.SourceConfig{Type: "internal", Options: map[string]any{"topic": "t"}}
			require.ErrorContains(t, validatePipeline(&tt.cfg, nil), tt.want)
			_, err := NewEventsBridge(&tt.cfg, newTestLogger())
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestCheckHoldSupportRejectsKnownReplyCapability(t *testing.T) {
	b := &EventsBridge{
		cfg:                         &config.Config{Source: connectors.SourceConfig{Type: "plugin"}, Runners: []connectors.RunnerConfig{{Type: "emit", Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}}},
		settlementCapabilitiesKnown: true,
		settlementCapabilities:      connectors.SettlementCapabilities{Reply: true},
	}
	require.ErrorContains(t, b.checkHoldSupport(), "source (plugin) retry.maxElapsed")

	b.settlementCapabilities.Reply = false
	require.NoError(t, b.checkHoldSupport())
	b.settlementCapabilitiesKnown = false
	require.NoError(t, b.checkHoldSupport())
}

func TestCheckHoldJoinsEveryError(t *testing.T) {
	useValidationPlugins(t)
	cfg := &config.Config{
		Source:     connectors.SourceConfig{Type: "http", Options: map[string]any{"address": "127.0.0.1:8080"}},
		Runners:    []connectors.RunnerConfig{{Type: "http", Options: map[string]any{"url": "http://127.0.0.1"}, Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}},
		AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{{Type: "emit", Retry: connectors.RunnerRetryConfig{MaxElapsed: time.Second}}}},
	}
	err := checkHold(cfg)
	require.Error(t, err)
	for _, want := range []string{"source (http) retry.maxElapsed", "runner 0 (http) retry.maxElapsed"} {
		require.True(t, strings.Contains(err.Error(), want), err.Error())
	}
}

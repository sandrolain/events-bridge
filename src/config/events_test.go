package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseEmitOptions(t *testing.T) {
	tests := []struct {
		name    string
		options map[string]any
		want    EmitOptions
		bad     bool
	}{
		{"defaults", map[string]any{"topic": "orders"}, EmitOptions{Topic: "orders", EventType: "orders", Timeout: 5 * time.Second}, false},
		{"all options", map[string]any{"topic": "orders.created", "eventType": "created", "metadata": []any{"id", "trace"}, "timeout": "2s", "delay": "3s", "ttl": "4s"}, EmitOptions{Topic: "orders.created", EventType: "created", Metadata: []string{"id", "trace"}, Timeout: 2 * time.Second, Delay: 3 * time.Second, TTL: 4 * time.Second}, false},
		{"empty metadata", map[string]any{"topic": "orders", "metadata": []any{}}, EmitOptions{Topic: "orders", EventType: "orders", Metadata: []string{}, Timeout: 5 * time.Second}, false},
		{"missing topic", map[string]any{}, EmitOptions{}, true},
		{"invalid topic", map[string]any{"topic": "Orders"}, EmitOptions{}, true},
		{"negative timeout", map[string]any{"topic": "orders", "timeout": "-1s"}, EmitOptions{}, true},
		{"negative delay", map[string]any{"topic": "orders", "delay": "-1s"}, EmitOptions{}, true},
		{"negative ttl", map[string]any{"topic": "orders", "ttl": "-1s"}, EmitOptions{}, true},
		{"unknown option", map[string]any{"topic": "orders", "extra": true}, EmitOptions{}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseEmitOptions(test.options)
			if test.bad {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, *got)
		})
	}
}

func TestParseInternalOptions(t *testing.T) {
	tests := []struct {
		name    string
		options map[string]any
		want    InternalOptions
		bad     bool
	}{
		{"defaults", map[string]any{"topic": "orders"}, InternalOptions{Topic: "orders", MaxDeliveries: 5, RetryDelay: time.Second, MaxRetryDelay: time.Minute}, false},
		{"all options", map[string]any{"topic": "orders-v2", "maxDeliveries": 3, "retryDelay": "2s", "maxRetryDelay": "3s"}, InternalOptions{Topic: "orders-v2", MaxDeliveries: 3, RetryDelay: 2 * time.Second, MaxRetryDelay: 3 * time.Second}, false},
		{"missing topic", map[string]any{}, InternalOptions{}, true},
		{"invalid topic", map[string]any{"topic": "orders/a"}, InternalOptions{}, true},
		{"zero deliveries", map[string]any{"topic": "orders", "maxDeliveries": 0}, InternalOptions{}, true},
		{"negative deliveries", map[string]any{"topic": "orders", "maxDeliveries": -1}, InternalOptions{}, true},
		{"zero retry delay", map[string]any{"topic": "orders", "retryDelay": "0s"}, InternalOptions{}, true},
		{"negative retry delay", map[string]any{"topic": "orders", "retryDelay": "-1s"}, InternalOptions{}, true},
		{"negative max retry delay", map[string]any{"topic": "orders", "maxRetryDelay": "-1s"}, InternalOptions{}, true},
		{"max delay below retry delay", map[string]any{"topic": "orders", "retryDelay": "2s", "maxRetryDelay": "1s"}, InternalOptions{}, true},
		{"unknown option", map[string]any{"topic": "orders", "extra": true}, InternalOptions{}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseInternalOptions(test.options)
			if test.bad {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, *got)
		})
	}
}

func TestBrokerConfiguration(t *testing.T) {
	tests := []struct {
		name, content string
		wantSync      time.Duration
		wantPending   int
		wantError     string
	}{
		{"unused broker omitted", "source: {type: cli}\n", 0, 0, ""},
		{"defaults", "source: {type: cli}\nbroker: {path: /var/lib/events.db}\n", 200 * time.Millisecond, 10000, ""},
		{"explicit zero sync interval", "source: {type: cli}\nbroker: {path: /var/lib/events.db, syncInterval: 0s, maxPending: 0}\n", 0, 10000, ""},
		{"explicit values", "source: {type: cli}\nbroker: {path: /var/lib/events.db, syncInterval: 3s, maxPending: 25}\n", 3 * time.Second, 25, ""},
		{"empty broker", "source: {type: cli}\nbroker:\n", 0, 0, "broker"},
		{"missing path", "source: {type: cli}\nbroker: {maxPending: 3}\n", 0, 0, "broker"},
		{"unknown broker option", "source: {type: cli}\nbroker: {path: db, extra: true}\n", 0, 0, "extra"},
		{"negative sync interval", "source: {type: cli}\nbroker: {path: db, syncInterval: -1s}\n", 0, 0, "syncInterval cannot be negative"},
		{"negative pending", "source: {type: cli}\nbroker: {path: db, maxPending: -1}\n", 0, 0, "maxPending cannot be negative"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := loadConfigContent(test.content, "yaml")
			if test.wantError != "" {
				require.ErrorContains(t, err, test.wantError)
				return
			}
			require.NoError(t, err)
			if cfg.Broker != nil {
				require.NotNil(t, cfg.Broker.SyncInterval)
				require.Equal(t, test.wantSync, *cfg.Broker.SyncInterval)
				require.Equal(t, test.wantPending, cfg.Broker.MaxPending)
			}
		})
	}
}

func TestBrokerEnvironmentOverrides(t *testing.T) {
	t.Setenv("EB_BROKER__PATH", "/env/events.db")
	t.Setenv("EB_BROKER__SYNCINTERVAL", "0s")
	t.Setenv("EB_BROKER__MAXPENDING", "12")
	cfg, err := loadConfigContent("source: {type: cli}\nbroker: {path: /file/events.db}\n", "yaml")
	require.NoError(t, err)
	require.Equal(t, "/env/events.db", cfg.Broker.Path)
	require.Equal(t, time.Duration(0), *cfg.Broker.SyncInterval)
	require.Equal(t, 12, cfg.Broker.MaxPending)
}

func TestEventPipelineTopology(t *testing.T) {
	broker := "broker: {path: /var/lib/events.db}\npipelines:\n"
	tests := []struct{ name, content, wantError string }{
		{"legacy without event keys", "pipelines:\n- name: plain\n  source: {type: cli}\n", ""},
		{"balanced event pipeline", broker + "- name: producer\n  source: {type: cli}\n  runners: [{type: emit, options: {topic: orders}}]\n- name: consumer\n  source: {type: internal, options: {topic: orders}}\n", ""},
		{"after reply and failure emit", broker + "- name: producer\n  source: {type: cli}\n  afterReply: {runners: [{type: emit, options: {topic: orders}}]}\n  onFailure: {runners: [{type: emit, options: {topic: errors}}]}\n- name: orders_consumer\n  source: {type: internal, options: {topic: orders}}\n- name: errors_consumer\n  source: {type: internal, options: {topic: errors}}\n", ""},
		{"acyclic chain", broker + "- name: first\n  source: {type: cli}\n  runners: [{type: emit, options: {topic: one}}]\n- name: second\n  source: {type: internal, options: {topic: one}}\n  runners: [{type: emit, options: {topic: two}}]\n- name: third\n  source: {type: internal, options: {topic: two}}\n", ""},
		{"missing broker", "pipelines:\n- name: producer\n  source: {type: cli}\n  runners: [{type: emit, options: {topic: orders}}]\n", "require broker"},
		{"emit without consumer", broker + "- name: producer\n  source: {type: cli}\n  runners: [{type: emit, options: {topic: orders}}]\n", `pipeline "producer" produces topic "orders"`},
		{"internal without producer", broker + "- name: consumer\n  source: {type: internal, options: {topic: orders}}\n", `pipeline "consumer" consumes topic "orders"`},
		{"self cycle", broker + "- name: loop\n  source: {type: internal, options: {topic: orders}}\n  runners: [{type: emit, options: {topic: orders}}]\n", `pipeline "loop" creates event cycle on topic "orders"`},
		{"two pipeline cycle", broker + "- name: first\n  source: {type: internal, options: {topic: two}}\n  runners: [{type: emit, options: {topic: one}}]\n- name: second\n  source: {type: internal, options: {topic: one}}\n  runners: [{type: emit, options: {topic: two}}]\n", "creates event cycle"},
		{"emit outside pipelines", "source: {type: cli}\nrunners: [{type: emit, options: {topic: orders}}]\n", "require pipelines"},
		{"internal outside pipelines", "source: {type: internal, options: {topic: orders}}\n", "require pipelines"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := loadConfigContent(test.content, "yaml")
			if test.wantError != "" {
				require.ErrorContains(t, err, test.wantError)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, cfg)
		})
	}
}

func TestEmitRunnerRejectsServices(t *testing.T) {
	_, err := loadConfigContent("broker: {path: db}\npipelines:\n- name: producer\n  source: {type: cli}\n  runners: [{type: emit, services: {}, options: {topic: orders}}]\n- name: consumer\n  source: {type: internal, options: {topic: orders}}\n", "yaml")
	require.ErrorContains(t, err, `pipeline "producer" emit runner does not support services`)
}

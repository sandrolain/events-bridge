package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

// TestRemovedOptionsStopStartup checks every option that was renamed or removed before v1.0.0.
func TestRemovedOptionsStopStartup(t *testing.T) {
	_, binary := builtBridge(t)
	type options = map[string]any
	jwt := options{"jwt": options{"failOnError": true}}
	tests := []struct {
		kind, connector, option string
		options                 options
	}{
		{"source", "cli", "envs", options{"envs": options{"A": "b"}}},
		{"runner", "cli", "envs", options{"envs": options{"A": "b"}}},
		{"source", "cli", "maxOutputSize", options{"maxOutputSize": 1}},
		{"runner", "cli", "maxOutputSize", options{"maxOutputSize": 1}},
		{"source", "coap", "maxPayloadSize", options{"maxPayloadSize": 1}},
		{"source", "coap", "tlsCertFile", options{"tlsCertFile": "a"}},
		{"source", "coap", "tlsKeyFile", options{"tlsKeyFile": "a"}},
		{"runner", "coap", "tlsCertFile", options{"tlsCertFile": "a"}},
		{"runner", "coap", "tlsKeyFile", options{"tlsKeyFile": "a"}},
		{"runner", "expr", "maxInputSize", options{"maxInputSize": 1}},
		{"runner", "expr", "maxOutputSize", options{"maxOutputSize": 1}},
		{"runner", "expr", "allowUndefined", options{"allowUndefined": true}},
		{"runner", "function", "environment", options{"environment": options{"A": "b"}}},
		{"source", "git", "verifySSL", options{"verifySSL": true}},
		{"source", "grpc", "maxReceiveMessageSize", options{"maxReceiveMessageSize": 1}},
		{"source", "http", "maxBodySize", options{"maxBodySize": 1}},
		{"source", "http", "maxHeaderSize", options{"maxHeaderSize": 1}},
		{"source", "http", "maxResponseSize", options{"maxResponseSize": 1}},
		{"runner", "http", "maxResponseSize", options{"maxResponseSize": 1}},
		{"source", "http", "failOnError", jwt},
		{"runner", "jsonata", "maxExprSize", options{"maxExprSize": 1}},
		{"runner", "jsonata", "maxInputSize", options{"maxInputSize": 1}},
		{"runner", "jsonata", "maxOutputSize", options{"maxOutputSize": 1}},
		{"runner", "jsonata", "maxMetadataValueSize", options{"maxMetadataValueSize": 1}},
		{"runner", "jsonlogic", "maxLogicSize", options{"maxLogicSize": 1}},
		{"runner", "jsonlogic", "maxInputSize", options{"maxInputSize": 1}},
		{"runner", "jsonlogic", "maxOutputSize", options{"maxOutputSize": 1}},
		{"runner", "jsonschema", "maxSchemaSize", options{"maxSchemaSize": 1}},
		{"runner", "jsonschema", "maxInputSize", options{"maxInputSize": 1}},
		{"source", "mcp", "maxBodySize", options{"maxBodySize": 1}},
		{"source", "mcp", "failOnError", jwt},
		{"source", "mqtt", "failOnError", jwt},
		{"source", "nats", "failOnError", jwt},
		{"runner", "plugin", "env", options{"plugin": options{"name": "a", "exec": "/a", "env": []string{"A=b"}}}},
		{"runner", "pubsub", "maxMessageSize", options{"maxMessageSize": 1}},
	}
	for _, tt := range tests {
		t.Run(tt.kind+"/"+tt.connector+"/"+tt.option, func(t *testing.T) {
			t.Parallel()
			component := options{"type": tt.connector, "options": tt.options}
			config := options{"source": component}
			if tt.kind == "runner" {
				config = options{
					"source":  options{"type": "http", "options": options{"address": "127.0.0.1:0"}},
					"runners": []any{component},
				}
			}
			data, err := yaml.Marshal(config)
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, data, 0o600))

			output, err := validateConfig(t, binary, path)
			require.Error(t, err, output)
			require.Regexp(t, `(?i)(invalid keys: |'?)[^\n]*`+tt.option, output)
			require.NotContains(t, output, "panic")
		})
	}
}

package bridge

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

// TestConnectorsRefuseBlocksThatAreNotEnabled loads every connector, so that a new one is covered.
func TestConnectorsRefuseBlocksThatAreNotEnabled(t *testing.T) {
	useConnectorPlugins(t)
	entries, err := os.ReadDir("../connectors")
	require.NoError(t, err)
	refused := map[string][]string{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		for _, kind := range []struct{ name, method, config string }{
			{"source", connectors.NewSourceMethodName, connectors.NewSourceConfigName},
			{"runner", connectors.NewRunnerMethodName, connectors.NewRunnerConfigName},
			{"service", connectors.NewServiceMethodName, connectors.NewServiceConfigName},
		} {
			files, err := filepath.Glob(filepath.Join("../connectors", entry.Name(), "*.go"))
			require.NoError(t, err)
			if !slices.ContainsFunc(files, func(file string) bool { return declaresFunction(t, file, kind.method) }) {
				continue
			}
			for block, settings := range map[string]map[string]any{
				"tls":  {"serverName": "example.com"},
				"jwt":  {"issuer": "issuer"},
				"sasl": {"username": "user"},
			} {
				_, _, err := utils.LoadPluginConfig[any](connectorPlugin(t, entry.Name()), kind.method, kind.config, map[string]any{block: settings})
				component := kind.name + " " + entry.Name()
				if err != nil && strings.Contains(err.Error(), "set "+block+".enabled to true") {
					refused[block] = append(refused[block], component)
					continue
				}
				require.ErrorContains(t, err, "invalid keys", "%s accepts a %s block that is not enabled", component, block)
			}
		}
	}
	require.Contains(t, refused["tls"], "source http")
	require.Contains(t, refused["tls"], "service pgsql")
	require.ElementsMatch(t, refused["jwt"], []string{"source http", "source mcp", "source mqtt", "source nats"})
	require.ElementsMatch(t, refused["sasl"], []string{"source kafka", "runner kafka"})
	t.Logf("tls: %v", refused["tls"])
}

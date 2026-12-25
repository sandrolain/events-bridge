package bridge

import (
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

// connectorPath returns the path to a connector plugin
// loadConnectorPlugin loads the plugin for a connector type from the executable's connectors directory.
func connectorPath(connectorType string) (string, error) {
	return utils.ConnectorPluginPath(connectorType)
}

func loadConnectorPlugin[R any](scope, connectorType string, method string, configMethod string, options map[string]any) (R, error) {
	path, err := utils.ConnectorPluginPath(connectorType)
	if err != nil {
		var zero R
		return zero, err
	}
	config, constructor, err := utils.LoadPluginConfig[R](path, method, configMethod, options)
	if err != nil {
		var zero R
		return zero, err
	}
	if scoped, ok := config.(connectors.ScopedConfig); ok {
		scoped.SetScope(scope)
	}
	return constructor(config)
}

package bridge

import (
	"fmt"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
)

// checkSourceReply fails when the source plugin needs source.reply and it is not enabled. It only
// decodes the plugin options, so it serves both startup and offline validation. Plugin load and
// option errors are left to the caller's own load of the plugin.
func checkSourceReply(source connectors.SourceConfig) error {
	if source.Reply {
		return nil
	}
	path, err := connectorPath(source.Type)
	if err != nil {
		return nil
	}
	return checkSourceReplyAt(path, source)
}

func checkSourceReplyAt(path string, source connectors.SourceConfig) error {
	parsed, _, err := utils.LoadPluginConfig[connectors.Source](path, connectors.NewSourceMethodName, connectors.NewSourceConfigName, source.Options)
	if err != nil {
		return nil
	}
	if requirement, ok := parsed.(connectors.SourceReplyRequirement); ok && requirement.RequiresSourceReply() && !source.Reply {
		return fmt.Errorf("source %q requires source.reply: true", source.Type)
	}
	return nil
}

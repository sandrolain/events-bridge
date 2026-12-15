// Command cli-function is an example program for the events-bridge CLI runner.
// It upper-cases the data, adds a metadata key, and responds on file descriptor 3.
package main

import (
	"bytes"
	"log/slog"
	"os"

	"github.com/sandrolain/events-bridge/sdk/cli"
)

func main() {
	logger := cli.Logger()

	msg, err := cli.ReadMessage(os.Stdin)
	if err != nil {
		logger.Error("read message", "error", err)
		os.Exit(1)
	}
	logger.Info("processing message", "bytes", len(msg.Data))

	if msg.Metadata == nil {
		msg.Metadata = map[string]string{}
	}
	msg.Metadata["processed-by"] = "cli-function-example"
	msg.Data = bytes.ToUpper(msg.Data)

	if err := cli.Respond(msg); err != nil {
		slog.Error("respond", "error", err)
		os.Exit(1)
	}
}

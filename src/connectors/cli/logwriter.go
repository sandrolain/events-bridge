package main

import "log/slog"

// cliLogLines returns the line sink for one command stream. Each line is logged at debug level.
func cliLogLines(logger *slog.Logger, stream string) func(line string) {
	return func(line string) {
		logger.Debug("CLI output", "type", stream, "line", line)
	}
}

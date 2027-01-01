package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/lmittmann/tint"
	"github.com/sandrolain/events-bridge/src/bridge"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/version"
)

func main() {
	if slices.Contains(os.Args[1:], "--version") {
		if _, err := fmt.Fprintln(os.Stdout, version.Get()); err != nil {
			fatal(slog.Default(), err, "failed to print the version")
		}
		return
	}

	if slices.Contains(os.Args[1:], "--help") || slices.Contains(os.Args[1:], "-h") {
		if _, err := fmt.Fprint(os.Stdout, usage); err != nil {
			fatal(slog.Default(), err, "failed to print the usage")
		}
		return
	}

	// Setup signal handling for graceful shutdown
	ctx, cancel := setupSignalHandling()
	defer cancel()

	// Setup logging
	logger, err := setupLogging(os.Stdout, os.Getenv("LOG_LEVEL"))
	if err != nil {
		fatal(slog.Default(), err, "failed to configure logging")
	}
	info := version.Get()
	logger.Info("starting events bridge", "version", info.Version, "commit", info.Commit, "go", info.GoVersion)

	command, err := parseCommand(os.Args[1:])
	if err != nil {
		fatal(logger, err, "invalid command line")
	}

	// Load configuration
	cfg, validateOnly, err := config.LoadConfigWithMode()
	if err != nil {
		fatal(logger, err, "failed to load configuration file")
	}

	if validateOnly {
		if err := bridge.Validate(cfg); err != nil {
			fatal(logger, err, "configuration validation failed")
		}
		for _, text := range bridge.Warnings(cfg) {
			logger.Warn("configuration warning", "warning", text)
		}
		logger.Info("configuration valid; connections and constructor checks were not performed")
		return
	}

	if command == functionManagerCommand {
		if err := bridge.RunFunctionManager(ctx, cfg, logger); err != nil {
			fatal(logger, err, "function manager stopped with error")
		}
		logger.Info("graceful shutdown completed")
		return
	}

	// Create pipeline supervisor
	supervisor, err := bridge.NewSupervisor(cfg, logger)
	if err != nil {
		fatal(logger, err, "failed to create pipeline supervisor")
	}
	defer func() {
		if err := supervisor.Close(); err != nil {
			logger.Error("failed to close supervisor", "error", err)
		}
	}()

	// Run all pipelines
	if err := supervisor.Run(ctx); err != nil && err != context.Canceled {
		if closeErr := supervisor.Close(); closeErr != nil {
			logger.Error("failed to close supervisor after run error", "error", closeErr)
		}
		fatal(logger, err, "bridge stopped with error")
	}

	if ctx.Err() != nil {
		logger.Info("shutdown signal received, cleaning up resources")
	}
	logger.Info("graceful shutdown completed")
}

const functionManagerCommand = "function-manager"

const usage = `Usage: events-bridge [function-manager] [flags]

Without a command, events-bridge runs the pipelines of the configuration.

Commands:
  function-manager            build and run the functions of the configuration

Flags:
  --config-file-path <path>   configuration file (default /etc/events-bridge/config.yaml)
  --config-content <text>     configuration text, in place of a file
  --config-format <format>    format of the text: yaml, yml or json
  --validate                  check the configuration and exit
  --version                   print the version and exit
  -h, --help                  print this help and exit
`

// valueFlags are the flags that take a value. The configuration loader reads them.
var valueFlags = []string{"--config-file-path", "--config-content", "--config-format"}

// checkFlags refuses an unknown flag, so that a mistyped --validate cannot start a bridge.
func checkFlags(args []string) error {
	for i := 0; i < len(args); i++ {
		name, _, hasValue := strings.Cut(args[i], "=")
		switch {
		case slices.Contains(valueFlags, name):
			if !hasValue {
				i++ // the value is the next argument
			}
		case args[i] == "--validate":
		default:
			return fmt.Errorf("unknown argument %q: see --help", args[i])
		}
	}
	return nil
}

// parseCommand returns the command of the arguments, or an empty string to run the bridge. A command
// comes first. A first argument that is not a flag must be one, so that a typo cannot start a bridge.
func parseCommand(args []string) (string, error) {
	if slices.Contains(args[min(1, len(args)):], functionManagerCommand) {
		return "", fmt.Errorf("the command %q must be the first and only command", functionManagerCommand)
	}
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return "", checkFlags(args)
	}
	if args[0] != functionManagerCommand {
		return "", fmt.Errorf("unknown command %q: the only command is %q", args[0], functionManagerCommand)
	}
	return args[0], checkFlags(args[1:])
}

// setupSignalHandling configures signal handling for graceful shutdown
func setupSignalHandling() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		slog.Info("received signal, initiating graceful shutdown", "signal", sig.String())
		cancel()
	}()

	return ctx, cancel
}

// setupLogging configures the global logger. An empty level selects info.
func setupLogging(w io.Writer, levelName string) (*slog.Logger, error) {
	level, err := parseLogLevel(levelName)
	if err != nil {
		return nil, err
	}
	logger := slog.New(tint.NewTextHandler(w, &tint.Options{
		Level:      level,
		TimeFormat: time.Kitchen,
	}))
	slog.SetDefault(logger)
	return logger.With("context", "main"), nil
}

func parseLogLevel(name string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid LOG_LEVEL %q: use debug, info, warn or error", name)
	}
}

func fatal(l *slog.Logger, err error, log string) {
	slog.Error(log, "error", err)
	os.Exit(1)
}

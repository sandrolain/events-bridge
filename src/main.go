package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lmittmann/tint"
	"github.com/sandrolain/events-bridge/src/bridge"
	"github.com/sandrolain/events-bridge/src/config"
)

func main() {
	// Setup signal handling for graceful shutdown
	ctx, cancel := setupSignalHandling()
	defer cancel()

	// Setup logging
	logger := setupLogging()

	// Load configuration
	cfg, validateOnly, err := config.LoadConfigWithMode()
	if err != nil {
		fatal(logger, err, "failed to load configuration file")
	}

	if validateOnly {
		if err := bridge.Validate(cfg); err != nil {
			fatal(logger, err, "configuration validation failed")
		}
		logger.Info("configuration valid; connections and constructor checks were not performed")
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

// setupLogging configures the global logger with custom options
func setupLogging() *slog.Logger {
	logger := slog.New(tint.NewTextHandler(os.Stdout, &tint.Options{
		Level:      slog.LevelDebug,
		TimeFormat: time.Kitchen,
	}))
	slog.SetDefault(logger)
	return logger.With("context", "main")
}

func fatal(l *slog.Logger, err error, log string) {
	slog.Error(log, "error", err)
	os.Exit(1)
}

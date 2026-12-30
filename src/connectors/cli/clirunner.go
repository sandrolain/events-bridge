package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/sandrolain/events-bridge/src/common/encdec"
	"github.com/sandrolain/events-bridge/src/common/logbound"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/subprocess"
)

const (
	defaultMaxOutputBytes int64 = 1 << 20
	// responseReadGrace bounds how long the response is read after the command has ended.
	responseReadGrace = 5 * time.Second
)

// Ensure CLIRunner implements runner.Runner
var _ connectors.Runner = &CLIRunner{}

type RunnerConfig struct {
	Command         string            `mapstructure:"command" validate:"required"`
	Timeout         time.Duration     `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	Args            []string          `mapstructure:"args"`
	Env             map[string]string `mapstructure:"env"`
	Format          string            `mapstructure:"format" default:"evbf" validate:"required,oneof=json cbor evbf"`
	MetadataKey     string            `mapstructure:"metadataKey" default:"metadata" validate:"required"`
	DataKey         string            `mapstructure:"dataKey" default:"data" validate:"required"`
	AllowedCommands []string          `mapstructure:"allowedCommands"`                  // Whitelist of allowed commands
	WorkDir         string            `mapstructure:"workDir"`                          // Working directory for command execution
	MaxOutputBytes  int64             `mapstructure:"maxOutputBytes" default:"1048576"` // Max output size in bytes (default 1MB)
	DenyEnvVars     []string          `mapstructure:"denyEnvVars"`                      // Blacklist of environment variables to filter
	UseShell        bool              `mapstructure:"useShell" default:"false"`         // Allow shell interpretation (dangerous, disabled by default)
}

func NewRunnerConfig() any {
	return new(RunnerConfig)
}

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	// Validate using common validation
	baseConfig := runnerToBaseConfig(cfg)
	if err := validateBaseConfig(baseConfig); err != nil {
		return nil, err
	}

	decoder, err := encdec.NewMessageDecoder(cfg.Format, cfg.MetadataKey, cfg.DataKey)
	if err != nil {
		return nil, fmt.Errorf("invalid format: %w", err)
	}

	executor, err := NewCommandExecutor(baseConfig, slog.Default().With("context", "CLI Runner"))
	if err != nil {
		return nil, err
	}

	runner := &CLIRunner{
		cfg:      cfg,
		slog:     executor.slog,
		executor: executor,
		decoder:  decoder,
	}

	return runner, nil
}

type CLIRunner struct {
	connectors.FaultGuard
	cfg      *RunnerConfig
	slog     *slog.Logger
	decoder  encdec.MessageDecoder
	executor *CommandExecutor
}

func (c *CLIRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	if err := parent.Err(); err != nil {
		return err
	}

	// The message goes to stdin and the result comes back on file descriptor 3.
	ctx, cancel := context.WithTimeout(parent, c.cfg.Timeout)
	defer cancel()

	d, err := c.decoder.EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("failed to encode message: %w", err)
	}

	response, err := c.runOnce(ctx, d)
	if err != nil {
		return fmt.Errorf("cli execution error: %w", err)
	}

	res, err := c.decoder.DecodeMessage(response)
	if err != nil {
		return fmt.Errorf("failed to decode message: %w", err)
	}

	err = msg.SetFromSourceMessage(res)
	if err != nil {
		return fmt.Errorf("failed to update message: %w", err)
	}

	return nil
}

// runOnce runs the command for one message. The response is read from file descriptor 3,
// while stdout and stderr are logged, bounded by MaxOutputBytes each.
func (c *CLIRunner) runOnce(ctx context.Context, input []byte) ([]byte, error) {
	if !subprocess.ResponseFDSupported() {
		return nil, errors.New("CLI runner responses use file descriptor 3, which this platform does not support")
	}

	limit := c.cfg.MaxOutputBytes
	if limit <= 0 {
		limit = defaultMaxOutputBytes
	}

	responseReader, responseWriter, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create response pipe: %w", err)
	}
	defer func() {
		_ = responseReader.Close() //nolint:errcheck // Closing during teardown is best effort.
	}()

	cmd := c.executor.CreateCommand(ctx)
	cmd.Stdin = bytes.NewReader(input)
	budget := logbound.NewBudget(logbound.DefaultMaxBytes, logbound.DefaultMaxLines, func() {
		c.slog.Warn("CLI output truncated", "maxBytes", logbound.DefaultMaxBytes, "maxLines", logbound.DefaultMaxLines)
	})
	stdoutLog := logbound.NewLineLogger(cliLogLines(c.slog, "stdout"))
	stderrLog := logbound.NewLineLogger(cliLogLines(c.slog, "stderr"))
	cmd.Stdout = budget.Writer(stdoutLog)
	cmd.Stderr = budget.Writer(stderrLog)
	cmd.ExtraFiles = []*os.File{responseWriter} // the command sees this as file descriptor 3
	subprocess.Configure(cmd)
	if err := cmd.Start(); err != nil {
		//nolint:errcheck // The command failed to start; close is best-effort cleanup.
		_ = responseWriter.Close()
		return nil, fmt.Errorf("failed to start command: %w", err)
	}
	//nolint:errcheck // The child owns the writer now; close is best-effort cleanup.
	_ = responseWriter.Close() // only the command writes the response now

	type readResult struct {
		data []byte
		err  error
	}
	read := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(io.LimitReader(responseReader, limit+1))
		read <- readResult{data: data, err: readErr}
	}()

	runErr := cmd.Wait()
	stdoutLog.Flush()
	stderrLog.Flush()
	if cleanupErr := subprocess.Cleanup(cmd); cleanupErr != nil {
		runErr = errors.Join(runErr, fmt.Errorf("stop command process group: %w", cleanupErr))
	}
	// Once the process group is gone the pipe reaches EOF. The deadline only guards against a
	// descendant that detached from the group and still holds the descriptor.
	//nolint:errcheck // A deadline is best effort after process-group cleanup.
	_ = responseReader.SetReadDeadline(time.Now().Add(responseReadGrace))
	result := <-read

	if runErr != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("command exceeded its timeout: %w", ctx.Err())
		}
		return nil, runErr
	}
	if result.err != nil {
		return nil, fmt.Errorf("read response: %w", result.err)
	}
	if int64(len(result.data)) > limit {
		return nil, fmt.Errorf("response exceeds the output limit of %d bytes", limit)
	}
	return result.data, nil
}

func (c *CLIRunner) Close() error {
	if c.executor != nil {
		return c.executor.Close()
	}
	return nil
}

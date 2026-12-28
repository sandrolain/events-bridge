package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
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

	// LongRunning enables target-like behavior: start process once and pipe messages to stdin
	// When false (default), runs command once per message and returns stdout as result
	LongRunning bool `mapstructure:"longRunning" default:"false"`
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

	// If configured as long-running, start the process now and keep pipes
	if cfg.LongRunning {
		ctx, cancel := context.WithCancel(context.Background())

		cmd := executor.CreateCommand(ctx)

		stdin, err := cmd.StdinPipe()
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to open stdin: %w", err)
		}

		stdout, err := cmd.StdoutPipe()
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to open stdout: %w", err)
		}

		stderr, err := cmd.StderrPipe()
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to open stderr: %w", err)
		}

		if err := cmd.Start(); err != nil {
			cancel()
			return nil, fmt.Errorf("failed to start command: %w", err)
		}

		runner.ctx = ctx
		runner.cancel = cancel
		runner.cmd = cmd
		runner.stdin = stdin
		runner.done = make(chan struct{})
		runner.waitDone = make(chan error, 1)

		go func() {
			defer runner.Recover("CLI runner command waiter", func() {
				runner.waitOnce.Do(func() {
					runner.waitDone <- errors.New("CLI command waiter panicked")
					close(runner.waitDone)
				})
				close(runner.done)
			})
			runner.waitCommand()
		}()
		go func() {
			defer runner.Recover("CLI runner stdout logger")
			PipeLogger(runner.slog, stdout, "stdout", ctx)
		}()
		go func() {
			defer runner.Recover("CLI runner stderr logger")
			PipeLogger(runner.slog, stderr, "stderr", ctx)
		}()

		runner.slog.Info("started CLI runner (long-running)", "command", cfg.Command, "args", cfg.Args, "format", cfg.Format)
	}

	return runner, nil
}

type CLIRunner struct {
	connectors.FaultGuard
	cfg      *RunnerConfig
	slog     *slog.Logger
	decoder  encdec.MessageDecoder
	executor *CommandExecutor
	// Long-running process fields (used when cfg.LongRunning == true)
	ctx    context.Context
	cancel context.CancelFunc

	cmd   *exec.Cmd
	stdin io.WriteCloser
	done  chan struct{}

	waitOnce sync.Once
	waitDone chan error

	exitErrMu sync.RWMutex
	exitErr   error

	writeMu sync.Mutex
}

func (c *CLIRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	if err := parent.Err(); err != nil {
		return err
	}

	// If configured as long-running, write to the already-running process stdin
	if c.cfg.LongRunning {
		// Check process state
		select {
		case <-c.done:
			if err := c.commandExitError(); err != nil {
				return err
			}
			return errors.New("cli command already exited")
		default:
		}

		encoded, err := c.decoder.EncodeMessage(msg)
		if err != nil {
			return err
		}

		if c.stdin == nil {
			return errors.New("stdin pipe not available")
		}

		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		if err := parent.Err(); err != nil {
			return err
		}

		if _, err := c.stdin.Write(encoded); err != nil {
			return fmt.Errorf("failed to write to CLI stdin: %w", err)
		}

		return nil
	}

	// Default per-message execution: the message goes to stdin, the result comes back on file descriptor 3.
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
	// If long-running, attempt graceful shutdown
	if c.cfg.LongRunning {
		if c.cancel == nil {
			// nothing to do
		} else {
			if c.stdin != nil {
				if err := c.stdin.Close(); err != nil {
					c.slog.Warn("failed to close stdin", "error", err)
				}
				c.stdin = nil
			}

			waitErr := c.waitForExit(c.cfg.Timeout)
			ctxErr := c.ctx.Err()

			c.cancel()
			c.cancel = nil

			if c.executor != nil {
				if err := c.executor.Close(); err != nil {
					c.slog.Warn("failed to close executor", "error", err)
				}
			}

			if waitErr != nil && ctxErr == nil {
				return fmt.Errorf("cli command exited with error: %w", waitErr)
			}
		}

		return nil
	}

	if c.executor != nil {
		return c.executor.Close()
	}
	return nil
}

// waitForExit waits for the long-running command to exit or kills it after timeout
func (c *CLIRunner) waitForExit(timeout time.Duration) error {
	if c.waitDone == nil {
		<-c.done
		return c.commandExitError()
	}

	select {
	case err, ok := <-c.waitDone:
		if ok {
			return err
		}
		return c.commandExitError()
	case <-time.After(timeout):
		if c.cmd != nil && c.cmd.Process != nil {
			if err := c.cmd.Process.Kill(); err != nil {
				c.slog.Warn("failed to kill process", "error", err)
			}
		}
		if err, ok := <-c.waitDone; ok {
			return err
		}
		return c.commandExitError()
	}
}

func (c *CLIRunner) waitCommand() {
	err := c.cmd.Wait()
	if err != nil && c.ctx.Err() != nil {
		err = nil
	}

	c.exitErrMu.Lock()
	c.exitErr = err
	c.exitErrMu.Unlock()

	c.waitOnce.Do(func() {
		c.waitDone <- err
		close(c.waitDone)
	})

	close(c.done)
}

func (c *CLIRunner) commandExitError() error {
	c.exitErrMu.RLock()
	defer c.exitErrMu.RUnlock()
	return c.exitErr
}

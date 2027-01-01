package main

import (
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

type SourceConfig struct {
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

func (*SourceConfig) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{}
}

func NewSourceConfig() any {
	return new(SourceConfig)
}

func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	// Validate using common validation
	baseConfig := sourceToBaseConfig(cfg)
	if err := validateBaseConfig(baseConfig); err != nil {
		return nil, err
	}

	decoder, err := encdec.NewMessageDecoder(cfg.Format, cfg.MetadataKey, cfg.DataKey)
	if err != nil {
		return nil, fmt.Errorf("invalid format: %w", err)
	}

	executor, err := NewCommandExecutor(baseConfig, slog.Default().With("context", "CLI Source"))
	if err != nil {
		return nil, err
	}

	return &CLISource{
		cfg:      cfg,
		slog:     executor.slog,
		executor: executor,
		decoder:  decoder,
	}, nil
}

type CLISource struct {
	connectors.FaultGuard
	cfg        *SourceConfig
	slog       *slog.Logger
	decoder    encdec.MessageDecoder
	executor   *CommandExecutor
	ctx        context.Context
	cancel     context.CancelFunc
	cmd        *exec.Cmd
	waitOnce   sync.Once
	waitDone   chan error
	streamDone chan struct{}
	stdout     io.ReadCloser
	stdoutLog  *logbound.LineLogger
	stderrLog  *logbound.LineLogger
	c          chan *message.RunnerMessage
}

func (s *CLISource) SettlementCapabilities() connectors.SettlementCapabilities {
	return s.cfg.SettlementCapabilities()
}

func (s *CLISource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.slog = connectors.LoggerFromContext(ctx)
	if s.c != nil {
		return nil, errors.New("produce already called")
	}

	ctx, cancel := context.WithCancel(context.Background())
	s.ctx = ctx
	s.cancel = cancel

	if !subprocess.ResponseFDSupported() {
		cancel()
		return nil, errors.New("CLI source messages use file descriptor 3, which this platform does not support")
	}

	// Messages arrive on file descriptor 3. Stdout and stderr are logged, never decoded.
	stream, streamWriter, err := os.Pipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create message pipe: %w", err)
	}

	cmd := s.executor.CreateCommand(ctx)
	stdoutLog := logbound.NewLineLogger(cliLogLines(s.slog, "stdout"))
	stderrLog := logbound.NewLineLogger(cliLogLines(s.slog, "stderr"))
	budget := logbound.NewBudget(logbound.DefaultMaxBytes, logbound.DefaultMaxLines, func() {
		s.slog.Warn("CLI output truncated", "maxBytes", logbound.DefaultMaxBytes, "maxLines", logbound.DefaultMaxLines)
	})
	cmd.Stdout = budget.Writer(stdoutLog)
	cmd.Stderr = budget.Writer(stderrLog)
	cmd.ExtraFiles = []*os.File{streamWriter} // the command sees this as file descriptor 3
	subprocess.Configure(cmd)

	if err := cmd.Start(); err != nil {
		//nolint:errcheck // Command startup failed; both closes are best-effort cleanup.
		_ = streamWriter.Close()
		//nolint:errcheck // Command startup failed; both closes are best-effort cleanup.
		_ = stream.Close()
		cancel()
		return nil, fmt.Errorf("failed to start command: %w", err)
	}
	//nolint:errcheck // The child owns the writer now; close is best-effort cleanup.
	_ = streamWriter.Close() // only the command writes messages now

	s.cmd = cmd
	s.stdout = stream
	s.stdoutLog = stdoutLog
	s.stderrLog = stderrLog
	s.c = make(chan *message.RunnerMessage, buffer)
	s.waitDone = make(chan error, 1)
	s.streamDone = make(chan struct{})

	s.slog.Info("started CLI source", "command", s.cfg.Command, "args", s.cfg.Args, "format", s.cfg.Format)

	go func() { defer s.Recover("CLI process waiter"); s.waitCommand() }()
	go func() {
		defer s.Recover("CLI stream consumer")
		defer close(s.streamDone)
		err := s.consumeStream(stream)
		if err != nil && s.ctx.Err() == nil {
			s.slog.Error("error consuming stream", "error", err)
			s.Fail("CLI stream consumer", err)
		}
	}()

	return s.c, nil
}

func (s *CLISource) Close() error {
	if s.cancel == nil {
		return nil
	}

	s.cancel()
	if s.stdout != nil {
		if err := s.stdout.Close(); err != nil {
			s.slog.Warn("failed to close stdout", "error", err)
		}
	}

	// Close the executor as well
	if s.executor != nil {
		if err := s.executor.Close(); err != nil {
			s.slog.Warn("failed to close executor", "error", err)
		}
	}

	if err := s.waitForCommandExit(); err != nil {
		return err
	}

	if s.streamDone != nil {
		<-s.streamDone
	}

	return nil
}

func (s *CLISource) waitForCommandExit() error {
	if s.waitDone == nil {
		return nil
	}

	select {
	case err, ok := <-s.waitDone:
		if ok && err != nil && s.ctx.Err() == nil {
			return fmt.Errorf("cli command exited with error: %w", err)
		}
	case <-time.After(s.cfg.Timeout):
		if s.cmd != nil && s.cmd.Process != nil {
			if err := s.cmd.Process.Kill(); err != nil {
				s.slog.Warn("failed to kill process", "error", err)
			}
		}
		if err, ok := <-s.waitDone; ok && err != nil && s.ctx.Err() == nil {
			return fmt.Errorf("cli command exited with error: %w", err)
		}
	}
	return nil
}

func (s *CLISource) consumeStream(r io.Reader) error {
	defer close(s.c)
	stream := s.decoder.DecodeStream(r)
	for {
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case payload, ok := <-stream:
			if !ok {
				s.slog.Debug("json stream closed")
				return nil
			}
			if payload.Error != nil {
				s.slog.Error("error decoding JSON payload", "error", payload.Error)
				continue
			}
			select {
			case s.c <- message.NewRunnerMessage(payload.Value):
			case <-s.ctx.Done():
				return s.ctx.Err()
			}
		}
	}
}

func (s *CLISource) waitCommand() {
	err := s.cmd.Wait()
	s.stdoutLog.Flush()
	s.stderrLog.Flush()
	if cleanupErr := subprocess.Cleanup(s.cmd); cleanupErr != nil {
		s.slog.Warn("failed to stop command process group", "error", cleanupErr)
	}
	if err != nil && s.ctx.Err() != nil {
		err = nil
	}
	s.waitOnce.Do(func() {
		s.waitDone <- err
		close(s.waitDone)
	})
}

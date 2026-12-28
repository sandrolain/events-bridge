package manager

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/eapache/go-resiliency/retrier"
	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
	"github.com/sandrolain/events-bridge/src/utils"
)

type PluginConfig struct {
	Scope          string            `mapstructure:"-"`
	Name           string            `mapstructure:"name" validate:"required"`
	Exec           string            `mapstructure:"exec" validate:"required"`
	Args           []string          `mapstructure:"args" validate:"omitempty"`
	Env            map[string]string `mapstructure:"env" validate:"omitempty"`
	Protocol       string            `mapstructure:"protocol" default:"unix" validate:"required,oneof=unix tcp"`
	Delay          time.Duration     `mapstructure:"delay" default:"500ms" validate:"omitempty"`
	Retry          int               `mapstructure:"retry" default:"3" validate:"omitempty,gt=0"`
	Output         bool              `mapstructure:"output"`
	StatusInterval time.Duration     `mapstructure:"statusInterval" default:"3s" validate:"omitempty"` // Interval to check status
	Timeout        time.Duration     `mapstructure:"timeout" default:"5s" validate:"omitempty"`        // Timeout for plugin operations
	// Security settings
	AllowedPluginsDir string `mapstructure:"allowedPluginsDir" validate:"omitempty"` // Directory where plugins must be located
	ExpectedSHA256    string `mapstructure:"expectedSHA256" validate:"omitempty"`    // Expected SHA256 hash of plugin binary
	VerifyHash        bool   `mapstructure:"verifyHash" default:"false"`             // Whether to verify plugin hash
	StrictValidation  bool   `mapstructure:"strictValidation" default:"true"`        // Enable strict security validation
}

type Plugin struct {
	ID       string
	Address  string
	Port     int
	Config   PluginConfig
	cmd      *exec.Cmd
	conn     *grpc.ClientConn
	client   proto.PluginServiceClient
	stopped  atomic.Bool
	stopOnce sync.Once
	started  atomic.Bool
	workers  sync.WaitGroup
	timeout  time.Duration
	slog     *slog.Logger
	ctx      context.Context
	cancel   context.CancelFunc
	// socketDir is the private directory that holds the unix socket of this plugin.
	socketDir   string
	pipeReaders []io.ReadCloser
}

// setupAddress configures the plugin address based on protocol
func (p *Plugin) setupAddress() (address string, err error) {
	cfg := p.Config
	switch cfg.Protocol {
	case "unix":
		// The socket lives in a directory only this user can access, so another local user cannot
		// create or replace it at a predictable /tmp path.
		dir, mkErr := os.MkdirTemp("", "eb-plugin-")
		if mkErr != nil {
			return "", fmt.Errorf("cannot create plugin socket directory: %w", mkErr)
		}
		p.socketDir = dir
		address = filepath.Join(dir, "p.sock")
		p.Address = fmt.Sprintf("unix://%s", address)
	case "tcp":
		var port int
		port, err = GetFreePort()
		if err != nil {
			return "", fmt.Errorf("cannot get free port: %w", err)
		}
		p.Port = port
		// TCP is bound to loopback only; the plugin is a local process.
		address = fmt.Sprintf("%s:%d", "127.0.0.1", p.Port)
		p.Address = fmt.Sprintf("%s:%d", "localhost", p.Port)
	default:
		return "", fmt.Errorf("unsupported protocol: %s", cfg.Protocol)
	}
	return address, nil
}

// outputLineLimit bounds the memory used for one line of plugin output. A longer line is forwarded
// as several lines.
const outputLineLimit = 64 * 1024

// handleStdoutPipe manages stdout from the plugin process
func (p *Plugin) handleStdoutPipe(stdout io.ReadCloser) {
	p.forwardOutput("stdout", stdout, func(s string) (int, error) { return os.Stdout.WriteString(s) })
}

// handleStderrPipe manages stderr from the plugin process
func (p *Plugin) handleStderrPipe(stderr io.ReadCloser) {
	p.forwardOutput("stderr", stderr, func(s string) (int, error) { return os.Stderr.WriteString(s) })
}

// forwardOutput passes plugin output to write, one prefixed line at a time, until the pipe
// ends. It must not stop earlier: closing the pipe can kill the plugin with SIGPIPE.
func (p *Plugin) forwardOutput(stream string, source io.ReadCloser, write func(string) (int, error)) {
	defer func() {
		if err := source.Close(); err != nil {
			p.slog.Error("Failed to close plugin output pipe", "name", p.Config.Name, "stream", stream, "err", err)
		}
	}()

	reader := bufio.NewReaderSize(source, outputLineLimit)
	continued := false
	for {
		line, more, err := reader.ReadLine()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, os.ErrClosed) {
				p.slog.Error("Failed to read plugin output", "name", p.Config.Name, "stream", stream, "err", err)
			}
			return
		}
		// A line that fills the buffer exactly ends with an empty fragment.
		if !continued || len(line) > 0 {
			if _, err := write(fmt.Sprintf("[PLUGIN: %s] %s\n", p.Config.Name, line)); err != nil {
				p.slog.Error("Error writing plugin output", "name", p.Config.Name, "stream", stream, "err", err)
			}
		}
		continued = more
	}
}

// setupOutputPipes configures stdout/stderr pipes if output is enabled
func (p *Plugin) setupOutputPipes() error {
	if !p.Config.Output {
		return nil
	}

	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		p.slog.Error("Cannot get stdout pipe", "name", p.Config.Name, "err", err)
		return err
	}
	p.pipeReaders = append(p.pipeReaders, stdout)
	p.workers.Add(1)
	go func() { defer p.workers.Done(); p.handleStdoutPipe(stdout) }()

	stderr, err := p.cmd.StderrPipe()
	if err != nil {
		p.slog.Error("Cannot get stderr pipe", "name", p.Config.Name, "err", err)
		return err
	}
	p.pipeReaders = append(p.pipeReaders, stderr)
	p.workers.Add(1)
	go func() { defer p.workers.Done(); p.handleStderrPipe(stderr) }()

	return nil
}

func (p *Plugin) Start() (err error) {
	cfg := p.Config

	// Security validations
	if err := p.validateSecurity(); err != nil {
		return fmt.Errorf("security validation failed: %w", err)
	}

	p.slog.Info("Starting plugin", "name", cfg.Name, "retries", cfg.Retry, "delay", cfg.Delay)

	// Setup address
	address, err := p.setupAddress()
	if err != nil {
		return err
	}

	if cfg.StatusInterval <= 0 {
		return fmt.Errorf("plugin status interval must be greater than zero, got %s", cfg.StatusInterval)
	}

	// Initialize context for goroutine management
	p.ctx, p.cancel = context.WithCancel(context.Background())

	p.cmd = exec.Command(cfg.Exec, cfg.Args...) // #nosec G204 - plugin execution requires external command execution
	env := os.Environ()
	keys := make([]string, 0, len(cfg.Env))
	for key := range cfg.Env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		env = append(env, fmt.Sprintf("%s=%s", key, cfg.Env[key]))
	}
	env = append(env, fmt.Sprintf("PLUGIN_ID=%s", p.ID))
	env = append(env, fmt.Sprintf("PLUGIN_PROTOCOL=%s", cfg.Protocol))
	env = append(env, fmt.Sprintf("PLUGIN_ADDRESS=%s", address))
	p.cmd.Env = env

	p.slog.Debug("Plugin start", "name", cfg.Name, "protocol", cfg.Protocol, "exec", cfg.Exec, "args", cfg.Args, "address", address)

	// Setup output pipes if enabled
	if err = p.setupOutputPipes(); err != nil {
		p.Stop()
		return err
	}

	err = p.cmd.Start()
	if err != nil {
		p.slog.Error("Cannot start plugin", "name", cfg.Name, "err", err)
		p.Stop()
		return
	}
	p.started.Store(true)

	err = p.connect()
	if err != nil {
		p.slog.Error("Cannot connect to plugin", "name", cfg.Name, "err", err, "retries", cfg.Retry, "delay", cfg.Delay)
		p.Stop()
		return
	}

	p.workers.Add(1)
	go func() { defer p.workers.Done(); p.startCheckStatus() }()

	return
}

func (p *Plugin) connect() (err error) {
	cfg := p.Config

	r := retrier.New(retrier.ConstantBackoff(cfg.Retry, cfg.Delay), nil)

	err = r.Run(func() (err error) {
		p.slog.Debug("Connecting to plugin", "name", cfg.Name, "addr", p.Address)
		p.conn, err = grpc.NewClient(p.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			p.slog.Error("Error connecting to plugin", "name", cfg.Name, "err", err)
			return
		}
		p.client = proto.NewPluginServiceClient(p.conn)
		sts, err := p.checkStatus(p.ctx)
		if err != nil {
			p.slog.Error("Failed to check status", "name", cfg.Name, "err", err)
			return
		}
		p.slog.Info("Connected to plugin", "name", cfg.Name, "status", sts.Status)

		if sts.Status != proto.Status_STATUS_READY {
			err = fmt.Errorf("plugin not ready")
			return
		}

		return
	})
	return
}

func (p *Plugin) startCheckStatus() {
	cfg := p.Config
	ticker := time.NewTicker(cfg.StatusInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			p.slog.Debug("Status check stopped due to context cancellation", "name", cfg.Name)
			return
		case <-ticker.C:
			if p.stopped.Load() {
				return
			}

			sts, e := p.checkStatus(p.ctx)
			if e != nil {
				p.slog.Error("Failed to check status", "name", cfg.Name, "err", e)
				continue
			}
			if sts.Status != proto.Status_STATUS_READY {
				p.slog.Error("Plugin is not ready", "name", cfg.Name, "status", sts.Status, "plugin_error", sts.GetError())
				continue
			}
			p.slog.Debug("Plugin status", "name", cfg.Name, "status", sts.Status)
		}
	}
}

func (p *Plugin) checkStatus(ctx context.Context) (sts *proto.StatusRes, err error) {
	statusCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	sts, err = p.client.Status(statusCtx, &proto.StatusReq{})
	if err != nil {
		err = fmt.Errorf("failed to check status: %w", err)
		return
	}
	if sts == nil {
		err = fmt.Errorf("failed to check status: nil status response")
		return
	}
	return
}

func (p *Plugin) validateSecurity() error {
	cfg := p.Config

	// Validate plugin name
	if err := ValidatePluginName(cfg.Name); err != nil {
		return fmt.Errorf("invalid plugin name: %w", err)
	}

	// Validate plugin path if strict validation is enabled
	if cfg.StrictValidation {
		if err := ValidatePluginPath(cfg.Exec, cfg.AllowedPluginsDir); err != nil {
			return fmt.Errorf("plugin path validation failed: %w", err)
		}
	}

	// Shared file check: absolute regular file, not writable by others, executable.
	absExec, err := filepath.Abs(cfg.Exec)
	if err != nil {
		return fmt.Errorf("failed to resolve plugin path: %w", err)
	}
	if err := utils.VerifyPluginFile(absExec, true, ""); err != nil {
		return fmt.Errorf("plugin file check failed: %w", err)
	}

	// Verify plugin hash if enabled
	if cfg.VerifyHash {
		if cfg.ExpectedSHA256 == "" {
			return fmt.Errorf("hash verification enabled but expectedSHA256 not provided")
		}
		if err := utils.VerifyPluginFile(absExec, true, cfg.ExpectedSHA256); err != nil {
			return fmt.Errorf("plugin hash verification failed: %w", err)
		}
		p.slog.Info("Plugin hash verified successfully", "name", cfg.Name)
	}

	// Validate environment variables
	if err := SanitizePluginEnv(cfg.Env); err != nil {
		return fmt.Errorf("invalid environment variables: %w", err)
	}

	// Validate arguments
	if err := ValidatePluginArgs(cfg.Args); err != nil {
		return fmt.Errorf("invalid plugin arguments: %w", err)
	}

	return nil
}

func (p *Plugin) Stop() {
	p.stopOnce.Do(p.stop)
}

func (p *Plugin) stop() {
	if p.socketDir != "" {
		defer func() {
			if err := os.RemoveAll(p.socketDir); err != nil {
				p.slog.Warn("cannot remove plugin socket directory", "name", p.Config.Name, "err", err)
			}
		}()
	}
	p.stopped.Store(true)
	if p.cancel != nil {
		p.cancel()
	}

	// One deadline covers the call and the exit. Without a successful call the process is killed now.
	deadline := time.Now()
	if p.client != nil {
		p.slog.Debug("Shutting down plugin", "name", p.Config.Name)
		limit := deadline.Add(p.timeout)
		ctx, cancel := context.WithDeadline(context.Background(), limit)
		_, err := p.client.Shutdown(ctx, &proto.ShutdownReq{})
		cancel()
		if err != nil {
			p.slog.Error("Error shutting down plugin", "name", p.Config.Name, "err", err)
		} else {
			deadline = limit
		}
	}
	p.stopProcess(deadline)

	// Closing the connection earlier would cancel calls that the plugin is still finishing.
	if p.conn != nil {
		p.slog.Debug("Closing connection to plugin", "name", p.Config.Name)
		if err := p.conn.Close(); err != nil {
			p.slog.Error("Error closing connection to plugin", "name", p.Config.Name, "err", err)
		}
	}
}

// stopProcess waits for the process to exit until the deadline, then kills it.
func (p *Plugin) stopProcess(deadline time.Time) {
	if !p.started.Load() {
		p.closePipeReaders()
		p.workers.Wait()
		return
	}

	// cmd.Wait closes the output pipes, so it runs after their readers reach EOF.
	exited := make(chan error, 1)
	go func() {
		p.workers.Wait()
		exited <- p.cmd.Wait()
	}()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var err error
	select {
	case err = <-exited:
	case <-timer.C:
		p.slog.Warn("Killing plugin that did not exit", "name", p.Config.Name)
		if killErr := p.cmd.Process.Kill(); killErr != nil {
			p.slog.Debug("Cannot kill plugin", "name", p.Config.Name, "err", killErr)
		}
		// A child of the plugin can hold the pipes open after the kill.
		p.closePipeReaders()
		err = <-exited
	}
	if err != nil {
		p.slog.Debug("Plugin process exited", "name", p.Config.Name, "err", err)
	}
}

func (p *Plugin) closePipeReaders() {
	for _, reader := range p.pipeReaders {
		if err := reader.Close(); err != nil {
			p.slog.Debug("Cannot close plugin output pipe", "name", p.Config.Name, "err", err)
		}
	}
}

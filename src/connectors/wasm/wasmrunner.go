// Package main implements the WASM connector for the Events Bridge.
//
// The WASM connector enables execution of WebAssembly modules as message processors,
// providing a secure, sandboxed environment for custom transformation logic.
//
// Key features:
//   - Sandboxed execution using wazero (no CGo dependencies)
//   - Configurable memory limits (MaxMemoryPages)
//   - Secure filesystem access via SafeFS with path whitelisting
//   - Environment variable filtering to prevent sensitive data leakage
//   - Read-only filesystem mounting by default
//   - Configurable execution timeouts
//
// Security architecture:
//   - WASM modules run in isolated instances (no shared state)
//   - Path traversal attacks prevented by SafeFS
//   - Resource exhaustion mitigated via memory limits
//   - Environment variables filtered using deny list
//   - All filesystem access goes through security checks
//
// Example configuration:
//
//	runners:
//	  - name: wasm-processor
//	    type: wasm
//	    config:
//	      path: ./processor.wasm
//	      maxMemoryPages: 512    # 32MB
//	      readOnlyMount: true
//	      allowedPaths:
//	        - data
//	        - public
//	      denyEnvVars:
//	        - AWS_SECRET_ACCESS_KEY
//	        - DATABASE_PASSWORD
//
// For more details on security implementation, see SECURITY.md and IMPLEMENTATION.md.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/common/encdec"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

// Ensure WasmRunner implements connectors.Runner
var _ connectors.Runner = &WasmRunner{}

// maxLogLineBytes bounds the pending line of logWriter. A longer line is logged in parts.
const maxLogLineBytes = 64 << 10

// logWriter is an io.Writer that writes to a slog.Logger at a specified level.
// It buffers partial writes until a newline is encountered to ensure complete log messages.
type logWriter struct {
	logger *slog.Logger
	level  slog.Level
	buf    bytes.Buffer
}

// Write implements io.Writer interface, writing data to the logger.
// Messages are buffered until a newline character is encountered, or until maxLogLineBytes,
// so a module cannot grow the buffer without bound.
// Each complete line is logged at the configured level with "wasm.stderr" context.
func (w *logWriter) Write(p []byte) (n int, err error) {
	n = len(p)
	for len(p) > 0 {
		part := p
		i := bytes.IndexByte(p, '\n')
		if i >= 0 {
			part = p[:i]
		}
		if room := maxLogLineBytes - w.buf.Len(); len(part) > room {
			w.buf.Write(part[:room])
			w.flush()
			p = p[room:]
			continue
		}
		w.buf.Write(part)
		if i < 0 {
			break
		}
		w.flush()
		p = p[i+1:]
	}
	return n, nil
}

// flush logs the pending line, if any, and empties the buffer.
func (w *logWriter) flush() {
	if line := w.buf.String(); line != "" {
		w.logger.Log(context.Background(), w.level, "wasm stderr", "message", line)
	}
	w.buf.Reset()
}

// RunnerConfig defines the configuration for the WASM runner with security enhancements.
// It provides options for sandboxing, resource limits, and access control.
type RunnerConfig struct {
	// Path is the filesystem path to the WASM module file
	Path string `mapstructure:"path" validate:"required"`

	// MountPath is the host directory to mount as filesystem for WASM module.
	// If empty, no filesystem is mounted.
	MountPath string `mapstructure:"mountPath"`

	// Timeout is the maximum execution time for processing a single message
	Timeout time.Duration `mapstructure:"timeout" default:"5s" validate:"required"`

	// Env contains environment variables to pass to the WASM module.
	// Variables in DenyEnvVars will be filtered out.
	Env map[string]string `mapstructure:"env"`

	// Args contains command-line arguments to pass to the WASM module
	Args []string `mapstructure:"args"`

	// Format specifies the message encoding format (json, cbor, or evbf)
	Format string `mapstructure:"format" default:"evbf" validate:"required,oneof=json cbor evbf"`

	// MetadataKey is the key name for metadata in json/cbor formats
	MetadataKey string `mapstructure:"metadataKey" default:"metadata" validate:"required"`

	// DataKey is the key name for data payload in json/cbor formats
	DataKey string `mapstructure:"dataKey" default:"data" validate:"required"`

	// Security enhancements

	// MaxMemoryPages limits the WASM module's memory usage.
	// Each page is 64KB. Default: 256 pages (16MB). Max: 65536 pages (4GB)
	MaxMemoryPages uint32 `mapstructure:"maxMemoryPages" default:"256" validate:"max=65536"`

	// ReadOnlyMount when true, mounts the filesystem in read-only mode.
	// When false, the module can write to the mounted paths.
	// Default: true (recommended for security)
	ReadOnlyMount bool `mapstructure:"readOnlyMount" default:"true"`

	// AllowedPaths is a whitelist of paths accessible within MountPath.
	// If empty, all paths under MountPath are accessible (subject to ReadOnlyMount).
	// Paths are relative to MountPath.
	AllowedPaths []string `mapstructure:"allowedPaths"`

	// DenyEnvVars is a blacklist of environment variable names to exclude.
	// Use this to prevent sensitive data (passwords, keys) from being exposed to WASM.
	DenyEnvVars []string `mapstructure:"denyEnvVars"`

	// MaxOutputBytes limits the stdout a module may write for one event. Exceeding it fails the event.
	// Default: 10 MiB.
	MaxOutputBytes int64 `mapstructure:"maxOutputBytes" default:"10485760" validate:"omitempty,gt=0"`
}

// limitedOutput keeps the stdout of a module up to limit bytes. A write that would pass the limit is
// refused and recorded, so the buffer stays bounded and the runner can report the limit.
type limitedOutput struct {
	bytes.Buffer
	limit    int64
	overflow bool
}

// errOutputLimit is returned to the module when it writes past the output limit.
var errOutputLimit = errors.New("wasm output limit exceeded")

// Write implements io.Writer. It refuses the write when the output would pass the limit.
func (o *limitedOutput) Write(p []byte) (int, error) {
	if o.overflow || int64(o.Len())+int64(len(p)) > o.limit {
		o.overflow = true
		return 0, errOutputLimit
	}
	return o.Buffer.Write(p)
}

// exceeded reports whether the module wrote past the limit.
func (o *limitedOutput) exceeded() bool { return o.overflow }

// WasmRunner executes WebAssembly modules to process messages.
//
// It provides:
//   - Sandboxed execution environment
//   - Configurable resource limits (memory, timeout)
//   - Secure filesystem access via SafeFS
//   - Environment variable filtering
//   - Thread-safe message processing
//
// The runner compiles WASM modules once and creates new instances for each
// message to ensure isolation between executions.
type WasmRunner struct {
	cfg       *RunnerConfig
	timeout   time.Duration         // Timeout for processing messages
	slog      *slog.Logger          // Logger instance
	rt        wazero.Runtime        // WASM runtime
	ctx       context.Context       // Background context
	mu        sync.Mutex            // Mutex for thread-safe operations
	wasmBytes []byte                // Compiled WASM bytecode
	module    wazero.CompiledModule // Compiled module for instantiation
	mounts    wazero.FSConfig       // Writable mounts, nil when the mount is read-only or absent
	decoder   encdec.MessageDecoder // Message encoder/decoder
	stopCh    chan struct{}         // Stop channel for graceful shutdown
}

// NewRunnerConfig creates a new RunnerConfig instance with default values.
//
// Default values:
//   - MaxMemoryPages: 256 (16MB)
//   - ReadOnlyMount: true
//   - AllowedPaths: empty (all paths allowed if whitelist disabled)
//   - DenyEnvVars: empty (no filtering)
//
// Returns:
//   - any: A pointer to RunnerConfig that can be populated via mapstructure
func NewRunnerConfig() any {
	return new(RunnerConfig)
}

// defaultMaxOutputBytes is the default limit for the stdout of one module run (10 MiB).
const defaultMaxOutputBytes = 10 << 20

// runtimeCreateMu guards creation of new wazero runtimes to prevent
// excessive parallel allocations during tests or high-concurrency scenarios.
//
// Note: This mutex protects runtime creation only, not module instantiation.
// Each module instance is created from a compiled module without additional locking.
var runtimeCreateMu sync.Mutex

// NewRunner creates a new WasmRunner instance from the provided configuration.
// It loads and compiles the WASM module, applies security restrictions, and prepares
// the runtime for message processing.
//
// Security features:
//   - Memory limits based on MaxMemoryPages configuration
//   - Filesystem sandboxing with SafeFS
//   - Environment variable filtering
//
// Returns an error if:
//   - Configuration is invalid
//   - WASM file cannot be read
//   - WASM module compilation fails
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	log := slog.Default().With("context", "WASM Runner")
	log.Info("loading wasm module", "path", cfg.Path)

	decoder, err := encdec.NewMessageDecoder(cfg.Format, cfg.MetadataKey, cfg.DataKey)
	if err != nil {
		return nil, fmt.Errorf("invalid format: %w", err)
	}

	var mounts wazero.FSConfig
	if cfg.MountPath != "" && !cfg.ReadOnlyMount {
		if mounts, err = writableMounts(cfg.MountPath, cfg.AllowedPaths); err != nil {
			return nil, err
		}
	}

	wasmBytes, err := os.ReadFile(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("failed to read wasm file: %w", err)
	}

	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = defaultMaxOutputBytes
	}

	ctx := context.Background()

	// Create runtime configuration with memory limits. Closing on context done lets the timeout stop
	// a module in an endless loop; without it the module keeps running and freezes the process.
	runtimeConfig := wazero.NewRuntimeConfig().WithCloseOnContextDone(true)
	if cfg.MaxMemoryPages > 0 {
		runtimeConfig = runtimeConfig.WithMemoryLimitPages(cfg.MaxMemoryPages)
	}

	runtimeCreateMu.Lock()
	rt := wazero.NewRuntimeWithConfig(ctx, runtimeConfig)
	runtimeCreateMu.Unlock()

	// Instantiate WASI before loading the module
	if _, err := wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
		return nil, fmt.Errorf("failed to instantiate WASI: %w", err)
	}

	cmod, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		if closeErr := rt.Close(ctx); closeErr != nil {
			log.Warn("failed to close runtime after compile error", "error", closeErr)
		}
		return nil, fmt.Errorf("failed to compile wasm module: %w", err)
	}

	return &WasmRunner{
		cfg:       cfg,
		slog:      log,
		ctx:       ctx,
		timeout:   cfg.Timeout,
		rt:        rt,
		wasmBytes: wasmBytes,
		module:    cmod,
		mounts:    mounts,
		decoder:   decoder,
		stopCh:    make(chan struct{}),
	}, nil
}

// Process executes the WASM module to process a single message.
// The message data is encoded and passed to the module via stdin,
// and the processed result is read from stdout.
//
// Security measures applied:
//   - Timeout enforcement to prevent infinite loops
//   - Environment variable filtering via filterEnvVars
//   - Filesystem access control via SafeFS
//   - Memory limits enforced by runtime configuration
//
// The execution flow:
//  1. Encode input message using configured format
//  2. Create module configuration with stdin/stdout
//  3. Apply security restrictions (env vars, filesystem)
//  4. Instantiate and execute WASM module with timeout
//  5. Decode output and update message
//
// Returns an error if:
//   - Message encoding/decoding fails
//   - WASM module execution fails
//   - Timeout is exceeded
func (w *WasmRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(parent)
	if err := parent.Err(); err != nil {
		return err
	}

	inData, err := w.decoder.EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("error encoding input data: %w", err)
	}

	logger.Debug("processing message", "timeout", w.timeout)

	stdin := bytes.NewReader(inData)
	stout := &limitedOutput{limit: w.cfg.MaxOutputBytes}
	stderr := &logWriter{logger: logger, level: slog.LevelError}

	config := wazero.NewModuleConfig().
		WithStdin(stdin).
		WithStdout(stout).
		WithStderr(stderr)

	if len(w.cfg.Args) > 0 {
		config = config.WithArgs(w.cfg.Args...)
	}

	// Filter environment variables based on DenyEnvVars
	if len(w.cfg.Env) > 0 {
		safeEnv := w.filterEnvVarsWithLogger(logger, w.cfg.Env)
		for k, v := range safeEnv {
			config = config.WithEnv(k, v)
		}
	}

	// Setup the filesystem if MountPath is specified
	if w.mounts != nil {
		config = config.WithFSConfig(w.mounts)
	} else if w.cfg.MountPath != "" {
		baseFS := os.DirFS(w.cfg.MountPath)
		safeFS := NewSafeFS(baseFS, w.cfg.AllowedPaths, w.cfg.ReadOnlyMount)
		config = config.WithFS(safeFS)
	}

	ctx, cancel := context.WithTimeout(parent, w.timeout)
	defer cancel()

	module, err := w.rt.InstantiateModule(ctx, w.module, config)
	if stout.exceeded() {
		return fmt.Errorf("wasm module output exceeds maxOutputBytes (%d bytes)", w.cfg.MaxOutputBytes)
	}
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			logger.Warn("wasm execution timeout")
		}
		return fmt.Errorf("failed to instantiate wasm module: %w", err)
	}
	defer func() {
		if err := module.Close(ctx); err != nil {
			logger.Error("failed to close wasm module", "err", err)
		}
	}()

	res, err := w.decoder.DecodeMessage(stout.Bytes())
	if err != nil {
		return fmt.Errorf("error decoding output data: %w", err)
	}

	err = msg.SetFromSourceMessage(res)
	if err != nil {
		return fmt.Errorf("error updating message: %w", err)
	}

	return nil
}

// writableMounts maps the mount directory into the module with write access. Without allowedPaths,
// the whole directory is mounted at the root of the module. Otherwise only each allowed path is
// mounted, at the same path in the module. WASI paths cannot leave a mount, so the module cannot
// reach other files of the host through a relative path.
func writableMounts(root string, allowedPaths []string) (wazero.FSConfig, error) {
	fsc := wazero.NewFSConfig()
	if len(allowedPaths) == 0 {
		return fsc.WithDirMount(root, "/"), nil
	}
	for _, allowed := range allowedPaths {
		clean := path.Clean(filepath.ToSlash(allowed))
		if clean == "." || clean == ".." || path.IsAbs(clean) || strings.HasPrefix(clean, "../") {
			return nil, fmt.Errorf("allowedPaths entry %q must be a relative path inside the mount when readOnlyMount is false", allowed)
		}
		dir := filepath.Join(root, filepath.FromSlash(clean))
		if info, err := os.Stat(dir); err != nil {
			return nil, fmt.Errorf("allowedPaths entry %q: %w", allowed, err)
		} else if !info.IsDir() {
			return nil, fmt.Errorf("allowedPaths entry %q must be a directory when readOnlyMount is false", allowed)
		}
		fsc = fsc.WithDirMount(dir, "/"+clean)
	}
	return fsc, nil
}

// filterEnvVars filters environment variables based on the deny list.
// Variables listed in DenyEnvVars configuration are excluded from the result.
// This prevents sensitive data (API keys, passwords, etc.) from being exposed to WASM.
//
// The filtering is case-sensitive and uses exact matching.
// If DenyEnvVars is empty or nil, all variables are passed through unchanged.
//
// Filtered variables are logged at debug level for audit purposes.
func (w *WasmRunner) filterEnvVars(env map[string]string) map[string]string {
	return w.filterEnvVarsWithLogger(w.slog, env)
}

func (w *WasmRunner) filterEnvVarsWithLogger(logger *slog.Logger, env map[string]string) map[string]string {
	if len(w.cfg.DenyEnvVars) == 0 {
		return env
	}

	// Create a set of denied variables for faster lookup
	denied := make(map[string]bool, len(w.cfg.DenyEnvVars))
	for _, key := range w.cfg.DenyEnvVars {
		denied[key] = true
	}

	// Filter out denied variables
	safeEnv := make(map[string]string)
	for k, v := range env {
		if !denied[k] {
			safeEnv[k] = v
		} else if w.slog != nil {
			logger.Debug("filtered out denied environment variable", "key", k)
		}
	}

	return safeEnv
}

// Close performs cleanup of the WASM runtime and associated resources.
// It closes the wazero runtime and marks the runner as stopped.
// This method is safe to call multiple times.
//
// Returns an error if the runtime fails to close cleanly.
func (w *WasmRunner) Close() error {
	w.slog.Info("closing wasm runner")
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.stopCh:
		// already closed
		return nil
	default:
		close(w.stopCh)
	}
	return w.rt.Close(w.ctx)
}

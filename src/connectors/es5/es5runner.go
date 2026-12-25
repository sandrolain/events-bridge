// Package main implements the ES5/JavaScript connector for the Events Bridge.
//
// The ES5 connector enables execution of JavaScript (ECMAScript 5.1) code
// as message processors using the goja runtime.
//
// Key features:
//   - ECMAScript 5.1 compatible JavaScript execution
//   - Isolated VM instances per message (no shared state)
//   - Configurable execution timeout
//   - Call stack size limits
//   - Optional script integrity verification via SHA256
//
// Security architecture:
//   - Each message runs in a fresh goja VM instance
//   - Stack overflow protection via MaxCallStackSize
//   - Timeout enforcement via interrupt mechanism
//   - Panic recovery prevents process crashes
//   - Script integrity verification (optional)
//
// Security limitations:
//   - Goja is NOT a complete sandbox (has access to Go runtime)
//   - No filesystem or network isolation
//   - Iteration limits not yet enforced
//   - Global object filtering not yet implemented
//   - Use with TRUSTED scripts only in production
//
// Example configuration:
//
//	runners:
//	  - name: js-processor
//	    type: es5
//	    config:
//	      path: ./processor.js
//	      timeout: 5s
//	      maxCallStackSize: 1000000
//	      verifyScriptHash: true
//	      expectedSHA256: "abc123..."
//
// For script integrity verification, generate hash with:
//
//	sha256sum processor.js
//
// WARNING: This connector executes arbitrary JavaScript code. Only use with
// scripts you trust. Consider using the WASM connector for untrusted code.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/dop251/goja"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

// Ensure ES5Runner implements models.Runner
var _ connectors.Runner = &ES5Runner{}

// RunnerConfig defines the configuration for the ES5/JavaScript runner with security enhancements.
//
// Security features:
//   - Script integrity verification via SHA256 hash
//   - Call stack size limits to prevent stack overflow
//   - Iteration limits to prevent infinite loops (future)
//   - Global API whitelisting (future)
type RunnerConfig struct {
	// Path is the filesystem path to the JavaScript file
	Path string `mapstructure:"path" validate:"required"`

	// Timeout is the maximum execution time for scripts
	Timeout time.Duration `mapstructure:"timeout" default:"5s" validate:"gt=0"`

	// MaxCallStackSize limits recursion depth (default: 1000000)
	MaxCallStackSize int `mapstructure:"maxCallStackSize" default:"1000000" validate:"gt=0"`

	// MaxIterations limits loop iterations (default: 100000)
	// Note: Currently not enforced, requires custom implementation
	MaxIterations int `mapstructure:"maxIterations" default:"100000" validate:"gt=0"`

	// VerifyScriptHash enables script integrity verification
	VerifyScriptHash bool `mapstructure:"verifyScriptHash" default:"false"`

	// ExpectedSHA256 is the expected hash of the script (required if VerifyScriptHash is true)
	ExpectedSHA256 string `mapstructure:"expectedSHA256" validate:"required_if=VerifyScriptHash true"`

	// AllowedGlobals is a whitelist of allowed global objects/functions
	// Note: Currently not enforced, requires custom implementation
	AllowedGlobals []string                             `mapstructure:"allowedGlobals"`
	Services       map[string]connectors.ServiceBinding `mapstructure:"-"`
}

// ES5Runner executes JavaScript code to process messages.
//
// Security considerations:
//   - Scripts run in isolated goja VM instances
//   - Call stack size is limited to prevent stack overflow
//   - Execution timeout prevents runaway scripts
//   - Optional script integrity verification via SHA256
//
// Known limitations:
//   - No complete sandbox (goja has access to Go runtime)
//   - Iteration limits not yet enforced
//   - Global object filtering not yet implemented
type ES5Runner struct {
	connectors.FaultGuard
	cfg     *RunnerConfig
	slog    *slog.Logger
	program *goja.Program
}

func (e *ES5Runner) ConfigureServices(services map[string]connectors.ServiceBinding) error {
	e.cfg.Services = services
	return nil
}

// NewRunnerConfig creates a new RunnerConfig instance with security defaults.
//
// Default values:
//   - Timeout: 5s
//   - MaxCallStackSize: 1000000
//   - MaxIterations: 100000
//   - VerifyScriptHash: false
//   - AllowedGlobals: empty (all globals allowed)
//
// Returns:
//   - any: A pointer to RunnerConfig that can be populated via mapstructure
func NewRunnerConfig() any {
	return new(RunnerConfig)
}

// NewRunner creates a new ES5Runner instance from the provided configuration.
// It loads and compiles the JavaScript program, optionally verifying its integrity.
//
// Security features:
//   - Script integrity verification via SHA256 (if enabled)
//   - Program compilation before execution
//   - Validation of all configuration parameters
//
// Parameters:
//   - anyCfg: Configuration object (must be *RunnerConfig)
//
// Returns:
//   - connectors.Runner: The configured ES5Runner
//   - error: Configuration errors, file read errors, or compilation errors
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	log := slog.Default().With("context", "ES5 Runner")
	log.Info("loading es5 program", "path", cfg.Path)

	src, err := os.ReadFile(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("failed to read js file: %w", err)
	}

	// Verify script integrity if enabled
	if cfg.VerifyScriptHash {
		if err := VerifyScriptIntegrity(src, cfg.ExpectedSHA256); err != nil {
			log.Error("script integrity verification failed", "error", err)
			return nil, fmt.Errorf("script integrity verification failed: %w", err)
		}
		log.Info("script integrity verified", "hash", cfg.ExpectedSHA256)
	}

	name := filepath.Base(cfg.Path)

	prog, err := goja.Compile(name, string(src), false)
	if err != nil {
		return nil, fmt.Errorf("failed to compile js: %w", err)
	}

	return &ES5Runner{
		cfg:     cfg,
		slog:    log,
		program: prog,
	}, nil
}

// Process executes the JavaScript program to process a message.
//
// Security measures:
//   - Each message runs in a new isolated VM instance
//   - Call stack size is limited via MaxCallStackSize
//   - Hard timeout enforced via interrupt mechanism
//   - Panic recovery prevents crashes
//
// Execution flow:
//  1. Create new VM with security restrictions
//  2. Set up interrupt channel for timeout
//  3. Inject message into VM context
//  4. Execute program in goroutine with panic recovery
//  5. Wait for completion or timeout
//
// Parameters:
//   - msg: The message to process
//
// Returns:
//   - error: Timeout, execution errors, or panic errors
func (e *ES5Runner) Process(parent context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(parent)
	if err := parent.Err(); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(parent, e.cfg.Timeout)
	defer cancel()

	// Create new VM instance for isolation
	vm := goja.New()

	// Apply security restrictions
	sandboxCfg := SandboxConfig{
		MaxIterations:    e.cfg.MaxIterations,
		MaxCallStackSize: e.cfg.MaxCallStackSize,
		AllowedGlobals:   e.cfg.AllowedGlobals,
		Logger:           logger,
	}

	if err := SetupSandbox(vm, sandboxCfg); err != nil {
		return fmt.Errorf("failed to setup sandbox: %w", err)
	}

	// Interrupt Goja only after the context ends. Interrupt takes an immediate
	// value, so passing a channel here interrupts every script at startup.
	go func() {
		defer e.Recover("ES5 context interrupt")
		<-ctx.Done()
		vm.Interrupt(ctx.Err())
	}()

	// Inject message into VM
	result := msg
	if err := vm.Set("message", result); err != nil {
		return fmt.Errorf("failed to set message: %w", err)
	}
	if err := bindServices(vm, ctx, e.cfg.Services); err != nil {
		return err
	}

	// Execute in goroutine with panic recovery
	type execution struct {
		err        error
		panicValue any
	}
	done := make(chan execution)
	go func() {
		defer func() {
			if value := recover(); value != nil {
				select {
				case done <- execution{panicValue: value}:
				case <-ctx.Done():
					e.Fail("ES5 evaluation", fmt.Errorf("evaluation panic: %T", value))
				}
			}
		}()
		_, err := vm.RunProgram(e.program)
		if err != nil {
			logger.Error("js execution failed", "error", err)
		}
		select {
		case done <- execution{err: err}:
		case <-ctx.Done():
		}
	}()

	// Wait for completion or timeout
	select {
	case <-ctx.Done():
		if ctx.Err() == context.Canceled {
			return fmt.Errorf("js execution canceled: %w", ctx.Err())
		}
		logger.Warn("js execution timeout", "timeout", e.cfg.Timeout)
		return fmt.Errorf("js execution timeout after %v: %w", e.cfg.Timeout, ctx.Err())
	case outcome := <-done:
		if outcome.panicValue != nil {
			panic(outcome.panicValue)
		}
		if outcome.err != nil {
			return fmt.Errorf("js execution error: %w", outcome.err)
		}
	}

	return nil
}

func bindServices(vm *goja.Runtime, ctx context.Context, services map[string]connectors.ServiceBinding) error {
	serviceNamespace := vm.NewObject()
	for alias, binding := range services {
		serviceObject, err := bindServiceOperations(vm, ctx, alias, binding)
		if err != nil {
			return err
		}
		if err := serviceNamespace.Set(alias, serviceObject); err != nil {
			return fmt.Errorf("failed to set service %q: %w", alias, err)
		}
	}
	if err := vm.Set("services", serviceNamespace); err != nil {
		return fmt.Errorf("failed to set services: %w", err)
	}
	return nil
}

func bindServiceOperations(vm *goja.Runtime, ctx context.Context, alias string, binding connectors.ServiceBinding) (*goja.Object, error) {
	serviceObject := vm.NewObject()
	if binding.Operations["get"] && binding.KeyValue != nil {
		if err := serviceObject.Set("get", bindServiceGet(vm, ctx, binding.KeyValue)); err != nil {
			return nil, fmt.Errorf("failed to set service %q get operation: %w", alias, err)
		}
	}
	if binding.Operations["set"] && binding.KeyValueWriter != nil {
		if err := serviceObject.Set("set", bindServiceSet(vm, ctx, binding.KeyValueWriter)); err != nil {
			return nil, fmt.Errorf("failed to set service %q set operation: %w", alias, err)
		}
	}
	if binding.Operations["delete"] && binding.KeyValueWriter != nil {
		if err := serviceObject.Set("delete", bindServiceDelete(vm, ctx, binding.KeyValueWriter)); err != nil {
			return nil, fmt.Errorf("failed to set service %q delete operation: %w", alias, err)
		}
	}
	if binding.Operations["query"] && binding.Query != nil {
		if err := serviceObject.Set("query", bindServiceQuery(vm, ctx, binding.Query)); err != nil {
			return nil, fmt.Errorf("failed to set service %q query operation: %w", alias, err)
		}
	}
	if binding.Operations["exec"] && binding.Exec != nil {
		if err := serviceObject.Set("exec", bindServiceExec(vm, ctx, binding.Exec)); err != nil {
			return nil, fmt.Errorf("failed to set service %q exec operation: %w", alias, err)
		}
	}
	return serviceObject, nil
}

func bindServiceGet(vm *goja.Runtime, ctx context.Context, reader connectors.KeyValueReader) func(goja.FunctionCall) goja.Value {
	return func(call goja.FunctionCall) goja.Value {
		value, found, err := reader.Get(ctx, call.Argument(0).String())
		if err != nil {
			panic(vm.NewGoError(err))
		}
		if !found {
			return goja.Null()
		}
		return vm.ToValue(string(value))
	}
}

func bindServiceSet(vm *goja.Runtime, ctx context.Context, writer connectors.KeyValueWriter) func(goja.FunctionCall) goja.Value {
	return func(call goja.FunctionCall) goja.Value {
		var ttl time.Duration
		if len(call.Arguments) > 2 && !goja.IsUndefined(call.Argument(2)) {
			seconds, ok := call.Argument(2).Export().(float64)
			if integer, isInteger := call.Argument(2).Export().(int64); isInteger {
				seconds, ok = float64(integer), true
			}
			if !ok || seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
				panic(vm.NewGoError(fmt.Errorf("ttlSeconds must be a non-negative number")))
			}
			nanoseconds := seconds * float64(time.Second)
			if nanoseconds > float64(math.MaxInt64) || (seconds > 0 && nanoseconds < 1) {
				panic(vm.NewGoError(fmt.Errorf("ttlSeconds is out of range")))
			}
			ttl = time.Duration(nanoseconds)
		}
		if err := writer.Set(ctx, call.Argument(0).String(), []byte(call.Argument(1).String()), ttl); err != nil {
			panic(vm.NewGoError(err))
		}
		return goja.Undefined()
	}
}

func bindServiceDelete(vm *goja.Runtime, ctx context.Context, writer connectors.KeyValueWriter) func(goja.FunctionCall) goja.Value {
	return func(call goja.FunctionCall) goja.Value {
		if err := writer.Delete(ctx, call.Argument(0).String()); err != nil {
			panic(vm.NewGoError(err))
		}
		return goja.Undefined()
	}
}

func bindServiceQuery(vm *goja.Runtime, ctx context.Context, query connectors.QueryExecutor) func(goja.FunctionCall) goja.Value {
	return func(call goja.FunctionCall) goja.Value {
		params := map[string]any{}
		if len(call.Arguments) > 1 && !goja.IsUndefined(call.Argument(1)) {
			var ok bool
			params, ok = call.Argument(1).Export().(map[string]any)
			if !ok {
				panic(vm.NewGoError(fmt.Errorf("query params must be an object")))
			}
		}
		rows, err := query.Query(ctx, call.Argument(0).String(), params)
		if err != nil {
			panic(vm.NewGoError(err))
		}
		return vm.ToValue(rows)
	}
}

func bindServiceExec(vm *goja.Runtime, ctx context.Context, executor connectors.CommandExecutor) func(goja.FunctionCall) goja.Value {
	return func(call goja.FunctionCall) goja.Value {
		params := map[string]any{}
		if len(call.Arguments) > 1 && !goja.IsUndefined(call.Argument(1)) {
			var ok bool
			params, ok = call.Argument(1).Export().(map[string]any)
			if !ok {
				panic(vm.NewGoError(fmt.Errorf("exec params must be an object")))
			}
		}
		result, err := executor.Exec(ctx, call.Argument(0).String(), params)
		if err != nil {
			panic(vm.NewGoError(err))
		}
		return vm.ToValue(result)
	}
}

// Close performs cleanup when the runner is no longer needed.
//
// Currently, ES5Runner has no resources to release, but this method
// is required by the connectors.Runner interface.
//
// Returns:
//   - error: Always nil
func (e *ES5Runner) Close() error {
	e.slog.Info("closing es5 runner")
	return nil
}

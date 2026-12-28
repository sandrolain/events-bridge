// Package main implements the JSONata connector for the Events Bridge.
//
// The JSONata connector enables data transformation using the JSONata 2.1.0+
// expression language — a powerful JSON query and transformation language
// ported from the reference JavaScript implementation.
//
// Key features:
//   - Full JSONata 2.1.0+ conformance (1273/1273 official test cases)
//   - Expression pre-compilation at startup for optimal throughput
//   - Thread-safe reusable evaluator across concurrent goroutines
//   - Optional LRU expression cache
//   - Optional exposure of message metadata as JSONata bindings
//   - Configurable execution timeout via context cancellation
//   - Input and output size limits
//
// JSONata expression context:
//   - The message payload (parsed JSON) is the root context ($)
//   - Metadata fields are accessible via the $metadata binding (if enabled)
//
// Example configuration:
//
//	runners:
//	  - type: jsonata
//	    options:
//	      expression: |
//	        {
//	          "id":    $.orderId,
//	          "total": $sum($.items.price),
//	          "user":  $metadata.userId
//	        }
//	      timeout: 5s
//	      exposeMetadata: true
//
//	  # Load expression from file
//	  - type: jsonata
//	    options:
//	      path: ./transforms/normalize.jsonata
//	      preservePayload: false
//	      timeout: 10s
//
// Security considerations:
//   - JSONata expressions run in a pure-Go evaluator with no filesystem or
//     network access.
//   - Custom functions are not supported in this connector to limit the attack
//     surface. Use the ES5 or WASM connectors when arbitrary callouts are needed.
//   - Always set MaxInputBytes and MaxOutputBytes to prevent memory exhaustion.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/recolabs/gnata"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

// Ensure JSONataRunner implements connectors.Runner at compile time.
var _ connectors.Runner = &JSONataRunner{}

// RunnerConfig holds the configuration for the JSONata runner connector.
type RunnerConfig struct {
	// Expression is an inline JSONata expression string.
	// Exactly one of Expression or Path must be provided.
	Expression string `mapstructure:"expression" validate:"excluded_with=Path Metadata|required_without=Path Metadata"`
	// Path is the file path to a JSONata expression file.
	// Exactly one of Expression or Path must be provided.
	Path string `mapstructure:"path" validate:"excluded_with=Expression Metadata|required_without=Expression Metadata"`
	// Metadata maps metadata keys to JSONata expressions.
	Metadata map[string]string `mapstructure:"metadata" validate:"excluded_with=Expression Path|required_without=Expression Path"`
	// OptionalMetadata lists metadata expression keys whose undefined results remove the key.
	OptionalMetadata []string `mapstructure:"optionalMetadata"`
	// MaxMetadataValueBytes limits each encoded metadata scalar value.
	MaxMetadataValueBytes int `mapstructure:"maxMetadataValueBytes" default:"1024" validate:"omitempty,gt=0"`

	// PreservePayload wraps the output as {"payload": <original>, "result": <output>}
	// when true, so that the original message data is preserved alongside the result.
	PreservePayload bool `mapstructure:"preservePayload"`

	// ExposeMetadata controls whether message metadata is made available as the
	// $metadata binding inside the JSONata expression. Defaults to true.
	ExposeMetadata bool `mapstructure:"exposeMetadata" default:"true"`

	// Timeout is the maximum allowed duration for a single expression evaluation.
	Timeout time.Duration `mapstructure:"timeout" default:"5s" validate:"required,gt=0,lte=60s"`

	// MaxExprBytes limits the byte size of the expression source (inline or file).
	MaxExprBytes int `mapstructure:"maxExprBytes" default:"100000" validate:"omitempty,gt=0,lte=1000000"`

	// MaxInputBytes limits the byte size of the incoming JSON payload.
	MaxInputBytes int `mapstructure:"maxInputBytes" default:"1048576" validate:"omitempty,gt=0"` // 1 MB

	// MaxOutputBytes limits the byte size of the serialised output.
	MaxOutputBytes int `mapstructure:"maxOutputBytes" default:"10485760" validate:"omitempty,gt=0"` // 10 MB

	// EnableCaching enables an LRU cache of compiled expressions inside the evaluator.
	EnableCaching bool `mapstructure:"enableCaching" default:"true"`

	// CacheSize sets the maximum number of entries in the expression cache.
	CacheSize int `mapstructure:"cacheSize" default:"256" validate:"omitempty,gt=0"`

	// EnableConcurrency enables concurrent sub-expression evaluation via goroutines.
	EnableConcurrency bool `mapstructure:"enableConcurrency" default:"true"`
}

// ValidateDecodedOptions enforces the runner mode rules during config validation.
func (c *RunnerConfig) ValidateDecodedOptions(_ map[string]any) error {
	return c.validate()
}

func (c *RunnerConfig) validate() error {
	setups := 0
	if c.Expression != "" {
		setups++
	}
	if c.Path != "" {
		setups++
	}
	if len(c.Metadata) > 0 {
		setups++
	}
	if setups != 1 {
		return fmt.Errorf("exactly one of expression, path, or metadata must be configured")
	}
	if len(c.Metadata) > 0 && c.PreservePayload {
		return fmt.Errorf("metadata cannot be combined with preservePayload")
	}
	if len(c.OptionalMetadata) > 0 && len(c.Metadata) == 0 {
		return fmt.Errorf("optionalMetadata requires metadata")
	}
	for _, key := range c.OptionalMetadata {
		if _, ok := c.Metadata[key]; !ok {
			return fmt.Errorf("optionalMetadata contains unknown key %q", key)
		}
	}
	for key := range c.Metadata {
		lower := strings.ToLower(key)
		if key == "" || strings.HasPrefix(lower, "eb.") || strings.HasPrefix(lower, "eb-") || strings.HasPrefix(lower, "mcp.") {
			return fmt.Errorf("invalid metadata key %q", key)
		}
	}
	return nil
}

// JSONataRunner transforms messages using a pre-compiled JSONata expression.
type JSONataRunner struct {
	cfg           *RunnerConfig
	slog          *slog.Logger
	expr          *gnata.Expression
	metadataExprs map[string]*gnata.Expression
	mu            sync.Mutex
	stop          chan struct{}
}

// NewRunnerConfig returns a new RunnerConfig instance for plugin loading conventions.
func NewRunnerConfig() any {
	return new(RunnerConfig)
}

// NewRunner creates and initialises a JSONataRunner from the supplied configuration.
// The expression is compiled once at startup so that per-message processing is as
// fast as possible.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	log := slog.Default().With("context", "JSONata Runner")
	if len(cfg.Metadata) > 0 {
		compiled, err := compileMetadataExpressions(cfg.Metadata, cfg.MaxExprBytes)
		if err != nil {
			return nil, err
		}
		return &JSONataRunner{cfg: cfg, slog: log, metadataExprs: compiled, stop: make(chan struct{})}, nil
	}

	// Load the expression source.
	var src string
	if cfg.Expression != "" {
		src = cfg.Expression
	} else {
		b, err := os.ReadFile(cfg.Path)
		if err != nil {
			return nil, fmt.Errorf("failed to read expression file: %w", err)
		}
		src = string(b)
	}

	// Enforce expression size limit.
	if cfg.MaxExprBytes > 0 && len(src) > cfg.MaxExprBytes {
		return nil, fmt.Errorf("expression size (%d bytes) exceeds maxExprBytes (%d bytes)", len(src), cfg.MaxExprBytes)
	}

	// Pre-compile the expression once.
	expr, err := gnata.Compile(src)
	if err != nil {
		return nil, fmt.Errorf("failed to compile jsonata expression: %w", err)
	}

	log.Info("jsonata expression compiled",
		"source", describeSource(cfg),
		"len", len(src),
		"caching", cfg.EnableCaching,
		"concurrency", cfg.EnableConcurrency,
	)

	return &JSONataRunner{
		cfg:  cfg,
		slog: log,
		expr: expr,
		stop: make(chan struct{}),
	}, nil
}

// Process applies the compiled JSONata expression to the message payload.
// The message payload must be valid JSON. The result replaces the payload
// unless PreservePayload is set.
func (r *JSONataRunner) Process(parent context.Context, msg *message.RunnerInput) (retErr error) {
	if len(r.metadataExprs) > 0 {
		defer func() {
			if retErr != nil {
				removeConfiguredMetadata(msg, r.cfg.Metadata)
			}
		}()
	}
	if err := parent.Err(); err != nil {
		if len(r.metadataExprs) > 0 {
			return fmt.Errorf("jsonata metadata evaluation canceled: %w", err)
		}
		return err
	}

	ctx, cancel := context.WithTimeout(parent, r.cfg.Timeout)
	defer cancel()

	metadata, data, err := msg.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("failed to get message metadata and data: %w", err)
	}

	// Enforce input size limit.
	if r.cfg.MaxInputBytes > 0 && len(data) > r.cfg.MaxInputBytes {
		return message.Permanent(fmt.Errorf("input size (%d bytes) exceeds maxInputBytes (%d bytes)", len(data), r.cfg.MaxInputBytes))
	}

	// Deserialise the payload into a generic map so JSONata can traverse it.
	var dataVal interface{}
	if err := json.Unmarshal(data, &dataVal); err != nil {
		return message.Permanent(fmt.Errorf("failed to unmarshal message data: %w", err))
	}
	if len(r.metadataExprs) > 0 && dataVal == nil {
		return message.Permanent(fmt.Errorf("metadata mode requires a non-null JSON payload"))
	}

	// Build per-call bindings.
	bindings := map[string]interface{}{}
	if r.cfg.ExposeMetadata && metadata != nil {
		bindings["metadata"] = metadataToInterface(metadata)
	}
	if len(r.metadataExprs) > 0 {
		return r.evaluateMetadata(ctx, msg, dataVal, metadata, bindings)
	}

	// Execute the expression.
	result, err := r.expr.EvalWithVars(ctx, dataVal, bindings)
	if err != nil {
		return fmt.Errorf("jsonata evaluation error: %w", err)
	}

	// Normalise evaluator-specific values so JSON null serialises correctly.
	result = gnata.NormalizeValue(result)

	// Optionally wrap the output together with the original payload.
	var out interface{}
	if r.cfg.PreservePayload {
		out = map[string]interface{}{
			"payload": dataVal,
			"result":  result,
		}
	} else {
		out = result
	}

	output, err := json.Marshal(out)
	if err != nil {
		return fmt.Errorf("failed to marshal jsonata result: %w", err)
	}

	// Enforce output size limit.
	if r.cfg.MaxOutputBytes > 0 && len(output) > r.cfg.MaxOutputBytes {
		return fmt.Errorf("output size (%d bytes) exceeds maxOutputBytes (%d bytes)", len(output), r.cfg.MaxOutputBytes)
	}

	msg.SetData(output)

	return nil
}

func compileMetadataExpressions(expressions map[string]string, maxExprBytes int) (map[string]*gnata.Expression, error) {
	keys := make([]string, 0, len(expressions))
	for key := range expressions {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	compiled := make(map[string]*gnata.Expression, len(keys))
	for _, key := range keys {
		if maxExprBytes > 0 && len(expressions[key]) > maxExprBytes {
			return nil, fmt.Errorf("metadata expression for key %q exceeds maxExprBytes", key)
		}
		expr, err := gnata.Compile(expressions[key])
		if err != nil {
			return nil, fmt.Errorf("failed to compile metadata expression for key %q: %w", key, err)
		}
		compiled[key] = expr
	}
	return compiled, nil
}

func (r *JSONataRunner) evaluateMetadata(ctx context.Context, msg *message.RunnerInput, data any, incoming map[string]string, bindings map[string]interface{}) error {
	if r.cfg.ExposeMetadata {
		bindings["metadata"] = metadataToInterface(incoming)
	}
	keys := make([]string, 0, len(r.metadataExprs))
	for key := range r.metadataExprs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	optional := make(map[string]bool, len(r.cfg.OptionalMetadata))
	for _, key := range r.cfg.OptionalMetadata {
		optional[key] = true
	}
	updated := make(map[string]string, len(incoming)+len(keys))
	for key, value := range incoming {
		updated[key] = value
	}
	maxSize := r.cfg.MaxMetadataValueBytes
	if maxSize == 0 {
		maxSize = 1024
	}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("jsonata metadata evaluation canceled: %w", err)
		}
		result, err := r.metadataExprs[key].EvalWithVars(ctx, data, bindings)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("jsonata metadata evaluation canceled: %w", ctx.Err())
			}
			return fmt.Errorf("jsonata metadata evaluation error for key %q", key)
		}
		if result == nil {
			if !optional[key] {
				return message.Permanent(fmt.Errorf("required metadata expression for key %q returned undefined", key))
			}
			updated[key] = ""
			continue
		}
		result = gnata.NormalizeValue(result)
		value, err := metadataScalar(result, maxSize)
		if err != nil {
			return message.Permanent(fmt.Errorf("invalid result for metadata key %q: %s", key, err))
		}
		updated[key] = value
	}
	msg.SetMetadata(updated)
	return nil
}

func metadataScalar(result any, maxSize int) (string, error) {
	switch value := result.(type) {
	case string:
		if len(value) > maxSize {
			return "", fmt.Errorf("value exceeds size limit")
		}
		return value, nil
	case bool, float64, int, int64, uint64:
		encoded, err := json.Marshal(value)
		if err != nil || len(encoded) > maxSize {
			return "", fmt.Errorf("value exceeds size limit")
		}
		return string(encoded), nil
	case nil:
		return "", fmt.Errorf("result is null")
	default:
		return "", fmt.Errorf("result must be a scalar")
	}
}

func removeConfiguredMetadata(msg *message.RunnerInput, configured map[string]string) {
	metadata, err := msg.GetMetadata()
	if err != nil {
		cleared := make(map[string]string, len(configured))
		for key := range configured {
			cleared[key] = ""
		}
		msg.SetMetadata(cleared)
		return
	}
	copied := make(map[string]string, len(metadata)+len(configured))
	for key, value := range metadata {
		copied[key] = value
	}
	for key := range configured {
		copied[key] = ""
	}
	msg.SetMetadata(copied)
}

// Close shuts down the runner and releases any held resources.
func (r *JSONataRunner) Close() error {
	r.slog.Info("closing jsonata runner")
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-r.stop:
		// Already closed.
	default:
		close(r.stop)
	}
	return nil
}

// normaliseResult converts evaluator-specific values to plain Go values,
// including JSON null sentinels to nil for JSON marshalling compatibility.
func normaliseResult(v interface{}) interface{} {
	return gnata.NormalizeValue(v)
}

// metadataToInterface converts a map[string]string to map[string]interface{}
// to satisfy EvalWithVars variable binding values.
func metadataToInterface(m map[string]string) map[string]interface{} {
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// describeSource returns a short human-readable label for log messages.
func describeSource(cfg *RunnerConfig) string {
	if cfg.Expression != "" {
		return "inline"
	}
	return cfg.Path
}

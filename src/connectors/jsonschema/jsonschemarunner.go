package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	onInvalidFail = "fail"
	onInvalidMark = "mark"

	genericError    = "schema validation failed"
	payloadTooLarge = "payload too large"
	maxErrorBytes   = 256
)

// RunnerConfig configures the jsonschema runner.
type RunnerConfig struct {
	Schema         string `mapstructure:"schema"`
	Path           string `mapstructure:"path"`
	OnInvalid      string `mapstructure:"onInvalid" default:"fail" validate:"omitempty,oneof=fail mark"`
	InvalidStatus  int    `mapstructure:"invalidStatus" validate:"omitempty,gte=400,lte=599"`
	MaxSchemaBytes int    `mapstructure:"maxSchemaBytes" default:"100000" validate:"omitempty,gt=0"`
	MaxInputBytes  int    `mapstructure:"maxInputBytes" default:"1048576" validate:"omitempty,gt=0"`
}

type JSONSchemaRunner struct {
	cfg    *RunnerConfig
	schema *jsonschema.Resolved
	slog   *slog.Logger
}

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(value any) (connectors.Runner, error) {
	cfg, ok := value.(*RunnerConfig)
	if !ok || cfg == nil {
		return nil, fmt.Errorf("invalid config type: %T", value)
	}
	if (cfg.Schema == "") == (cfg.Path == "") {
		return nil, fmt.Errorf("exactly one of schema or path is required")
	}
	if cfg.OnInvalid == "" {
		cfg.OnInvalid = onInvalidFail
	}
	if cfg.OnInvalid != onInvalidFail && cfg.OnInvalid != onInvalidMark {
		return nil, fmt.Errorf("onInvalid must be fail or mark")
	}
	if cfg.InvalidStatus != 0 && (cfg.OnInvalid != onInvalidMark || cfg.InvalidStatus < 400 || cfg.InvalidStatus > 599) {
		return nil, fmt.Errorf("invalidStatus requires onInvalid mark and must be 400..599")
	}
	if cfg.MaxSchemaBytes == 0 {
		cfg.MaxSchemaBytes = 100000
	}
	if cfg.MaxSchemaBytes < 1 {
		return nil, fmt.Errorf("maxSchemaBytes must be positive")
	}
	if cfg.MaxInputBytes == 0 {
		cfg.MaxInputBytes = 1 << 20
	}
	if cfg.MaxInputBytes < 1 {
		return nil, fmt.Errorf("maxInputBytes must be positive")
	}
	b := []byte(cfg.Schema)
	var err error
	if cfg.Path != "" {
		b, err = readSchema(cfg.Path, cfg.MaxSchemaBytes)
		if err != nil {
			return nil, fmt.Errorf("failed to read schema: %w", err)
		}
	}
	if len(b) > cfg.MaxSchemaBytes {
		return nil, fmt.Errorf("schema exceeds maxSchemaBytes")
	}
	var s jsonschema.Schema
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("invalid schema JSON")
	}
	switch s.Schema {
	case "", "http://json-schema.org/draft-07/schema#", "https://json-schema.org/draft-07/schema#", "https://json-schema.org/draft/2020-12/schema":
	default:
		return nil, fmt.Errorf("unsupported schema version")
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		return nil, fmt.Errorf("invalid schema: %w", err)
	}
	return &JSONSchemaRunner{cfg: cfg, schema: resolved, slog: slog.Default().With("context", "JSON Schema Runner")}, nil
}

// readSchema reads at most one byte more than the limit from a regular file.
func readSchema(path string, limit int) (data []byte, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q is not a regular file", path)
	}
	file, err := os.Open(path) // #nosec G304 -- the path is operator configuration
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	return io.ReadAll(io.LimitReader(file, int64(limit)+1))
}

// safeValidationError keeps only the schema location and the failing keyword: library
// messages quote payload values and property names.
func safeValidationError(err error) string {
	parts := strings.Split(err.Error(), ": ")
	if len(parts) < 2 {
		return genericError
	}
	var chain []string
	for _, part := range parts {
		if strings.HasPrefix(part, "validating ") {
			location := strings.TrimPrefix(part, "validating ")
			if location == "" || strings.ContainsAny(location, "\r\n") {
				return genericError
			}
			chain = append(chain, "validating "+location)
			continue
		}
		// This message has no keyword prefix; the property names that follow are payload data.
		if len(chain) > 0 && strings.HasPrefix(part, "unexpected additional properties ") {
			part = "additionalProperties"
		}
		if len(chain) == 0 || part == "" || strings.ContainsAny(part, " \t\r\n") {
			return genericError
		}
		// Some keywords are followed by a property name, as in dependentRequired["name"].
		part, _, _ = strings.Cut(part, "[")
		text := strings.Join(append(chain, part), ": ")
		if len(text) > maxErrorBytes {
			return strings.ToValidUTF8(text[:maxErrorBytes], "")
		}
		return text
	}
	return genericError
}

func (r *JSONSchemaRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, data, err := msg.GetMetadataAndData()
	if err != nil {
		return err
	}
	if len(data) > r.cfg.MaxInputBytes {
		return r.invalid(msg, payloadTooLarge)
	}
	value, err := decodePayload(data)
	if err != nil {
		return r.invalid(msg, err.Error())
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.schema.Validate(value); err != nil {
		return r.invalid(msg, safeValidationError(err))
	}
	if r.cfg.OnInvalid == onInvalidMark {
		msg.AddMetadata("schema.valid", "true")
		msg.AddMetadata("schema.error", "")
	}
	return nil
}

func (r *JSONSchemaRunner) invalid(msg *message.RunnerInput, text string) error {
	if r.cfg.OnInvalid != onInvalidMark {
		return message.Permanent(fmt.Errorf("%s", text))
	}
	msg.AddMetadata("schema.valid", "false")
	msg.AddMetadata("schema.error", text)
	if r.cfg.InvalidStatus != 0 {
		msg.AddMetadata("reply."+message.ReplyStatusKey, strconv.Itoa(r.cfg.InvalidStatus))
	}
	return nil
}

func (r *JSONSchemaRunner) Close() error { r.slog.Info("closing jsonschema runner"); return nil }

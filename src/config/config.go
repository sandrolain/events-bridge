package config

import (
	"fmt"
	"log/slog"
	"os"

	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/go-viper/mapstructure/v2"
	kjson "github.com/knadh/koanf/parsers/json"
	kyaml "github.com/knadh/koanf/parsers/yaml"
	kenv "github.com/knadh/koanf/providers/env"
	kfile "github.com/knadh/koanf/providers/file"
	kraw "github.com/knadh/koanf/providers/rawbytes"
	kfn "github.com/knadh/koanf/v2"
)

const configFormatYAML = "yaml"

func LoadConfig() (*Config, error) {
	cfg, _, err := LoadConfigWithMode()
	return cfg, err
}

// LoadConfigWithMode loads configuration and reports whether offline validation was requested.
func LoadConfigWithMode() (*Config, bool, error) {
	// Precedence: CLI > Env
	envCfg, err := loadEnvConfig()
	if err != nil {
		return nil, false, fmt.Errorf("failed to load environment configuration: %w", err)
	}

	// Apply CLI overrides on top of envs
	if err := applyCLIOverrides(envCfg); err != nil {
		return nil, false, fmt.Errorf("failed to apply CLI overrides: %w", err)
	}

	// Validate after merging
	validate := validator.New()
	if err := validate.Struct(envCfg); err != nil {
		return nil, false, fmt.Errorf("failed to validate configuration options: %w", err)
	}

	if envCfg.ConfigContent != "" {
		slog.Info("loading configuration from content", "format", envCfg.ConfigFormat)
		cfg, err := loadConfigContent(envCfg.ConfigContent, envCfg.ConfigFormat)
		return cfg, envCfg.ValidateOnly, err
	}

	slog.Info("loading configuration file", "path", envCfg.ConfigFilePath)
	cfg, err := loadConfigFile(envCfg.ConfigFilePath)
	return cfg, envCfg.ValidateOnly, err
}

// parseStringArg extracts a string value from CLI argument
func parseStringArg(args []string, i int, argName string) (value string, newIndex int, err error) {
	arg := args[i]
	prefix := argName + "="

	if strings.HasPrefix(arg, prefix) {
		value = strings.TrimPrefix(arg, prefix)
		if strings.TrimSpace(value) == "" {
			return "", i, fmt.Errorf("%s cannot be empty", argName)
		}
		return value, i, nil
	}

	// Check for separate value argument
	if i+1 >= len(args) {
		return "", i, fmt.Errorf("%s requires a value", argName)
	}

	value = args[i+1]
	if strings.TrimSpace(value) == "" {
		return "", i, fmt.Errorf("%s cannot be empty", argName)
	}
	return value, i + 1, nil
}

// applyCLIOverrides sets EnvConfig fields from CLI flags if provided.
// Supported flags (long form only):
//
//	--config-file-path <path> | --config-file-path=<path>
//	--config-content <yaml|json string> | --config-content=<...>
//	--config-format <yaml|yml|json> | --config-format=<yaml|yml|json>
//	--validate
//
// CLI values take precedence over environment variables.
func applyCLIOverrides(cfg *EnvConfig) error {
	args := os.Args[1:]
	supportedFormats := map[string]bool{configFormatYAML: true, "yml": true, "json": true}

	for i := 0; i < len(args); i++ {
		arg := args[i]
		var value string
		var err error

		switch {
		case arg == "--validate":
			cfg.ValidateOnly = true

		case strings.HasPrefix(arg, "--config-file-path="), arg == "--config-file-path":
			value, i, err = parseStringArg(args, i, "--config-file-path")
			if err != nil {
				return err
			}
			cfg.ConfigFilePath = value

		case strings.HasPrefix(arg, "--config-content="), arg == "--config-content":
			value, i, err = parseStringArg(args, i, "--config-content")
			if err != nil {
				return err
			}
			cfg.ConfigContent = value

		case strings.HasPrefix(arg, "--config-format="), arg == "--config-format":
			value, i, err = parseStringArg(args, i, "--config-format")
			if err != nil {
				return err
			}
			if !supportedFormats[strings.ToLower(value)] {
				return fmt.Errorf("unsupported config format: %s (supported: yaml, yml, json)", value)
			}
			cfg.ConfigFormat = value
		}
	}
	return nil
}

// loadEnvConfig loads EnvConfig using Koanf env provider.
// It reads environment variables and fills EnvConfig based on struct `env` tags.
// Defaults: if neither content nor path is provided, sets ConfigFilePath to "/etc/events-bridge/config.yaml".
func loadEnvConfig() (*EnvConfig, error) {
	k := kfn.New(".")
	// Load all envs; unmarshal will pick only those matching the struct tags
	if err := k.Load(kenv.Provider("", ".", func(s string) string { return s }), nil); err != nil {
		return nil, fmt.Errorf("failed to load env variables: %w", err)
	}
	ec := &EnvConfig{}
	if err := k.UnmarshalWithConf("", ec, kfn.UnmarshalConf{Tag: "env"}); err != nil {
		return nil, fmt.Errorf("failed to unmarshal env config: %w", err)
	}
	// Apply default path if nothing provided
	if ec.ConfigContent == "" && strings.TrimSpace(ec.ConfigFilePath) == "" {
		ec.ConfigFilePath = "/etc/events-bridge/config.yaml"
	}
	return ec, nil
}

// LoadConfigFile loads configuration from a file (YAML or JSON) and merges environment overrides.
// Environment variables use the prefix "EB_" and map to keys by:
// - trimming the prefix
// - lowercasing
// - replacing "__" with "." (double underscore denotes nesting)
// Arrays can be indexed with segments like "__0".
func loadConfigFile(path string) (cfg *Config, err error) {
	absPath, e := filepath.Abs(path)
	if e != nil {
		return nil, e
	}

	info, e := os.Stat(absPath)
	if e != nil {
		return nil, fmt.Errorf("error opening config file: %w", e)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("configuration file %s is a directory, not a file; docker run -v creates one when the source file does not exist", absPath)
	}

	ext := strings.ToLower(filepath.Ext(absPath))
	var parser kfn.Parser
	switch ext {
	case ".yaml", ".yml":
		parser = kyaml.Parser()
	case ".json":
		parser = kjson.Parser()
	default:
		return nil, &UnsupportedExtensionError{Extension: ext}
	}

	k := kfn.New(".")
	if e = k.Load(kfile.Provider(absPath), parser); e != nil {
		return nil, fmt.Errorf("error loading config file: %w", e)
	}
	return decodeAndNormalizeConfig(k)
}

// LoadConfigContent loads configuration from raw YAML/JSON content and merges environment overrides.
// If format is empty, attempts to auto-detect (JSON if trimmed content starts with '{').
func loadConfigContent(content string, format string) (cfg *Config, err error) {
	trimmed := strings.TrimSpace(content)
	f := strings.ToLower(strings.TrimSpace(format))
	var parser kfn.Parser
	switch f {
	case configFormatYAML, "yml":
		parser = kyaml.Parser()
	case "json":
		parser = kjson.Parser()
	case "":
		if strings.HasPrefix(trimmed, "{") {
			parser = kjson.Parser()
		} else {
			parser = kyaml.Parser()
		}
	default:
		return nil, &UnsupportedExtensionError{Extension: f}
	}

	k := kfn.New(".")
	if err = k.Load(kraw.Provider([]byte(content)), parser); err != nil {
		return nil, fmt.Errorf("error loading config content: %w", err)
	}
	return decodeAndNormalizeConfig(k)
}

func decodeAndNormalizeConfig(k *kfn.Koanf) (*Config, error) {
	if err := strictCoreDecode(k); err != nil {
		return nil, fmt.Errorf("error unmarshalling config: %w", err)
	}
	if err := loadEnv(k); err != nil {
		return nil, err
	}
	raw := k.Raw()
	if err := validateRawPipelineShape(raw); err != nil {
		return nil, err
	}
	if err := validateRawBrokerShape(raw); err != nil {
		return nil, err
	}
	if err := checkOnFailureKeys(raw); err != nil {
		return nil, err
	}
	if err := checkDeduplicationKey(raw); err != nil {
		return nil, err
	}
	cfg := &Config{}
	if err := k.UnmarshalWithConf("", cfg, kfn.UnmarshalConf{Tag: configFormatYAML}); err != nil {
		return nil, fmt.Errorf("error unmarshalling config: %w", err)
	}
	if err := normalizePipelineSections(cfg); err != nil {
		return nil, err
	}
	if err := normalizeBroker(cfg.Broker); err != nil {
		return nil, err
	}
	if err := normalizeDashboardConfig(&cfg.Dashboard); err != nil {
		return nil, err
	}
	if err := validatePipelineConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateEventTopology(cfg); err != nil {
		return nil, err
	}
	if err := validateStruct(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// validateStruct checks the struct tags. With named pipelines the top-level source is
// absent, and each pipeline source is checked by validatePipelineConfig.
func validateStruct(cfg *Config) error {
	validate := validator.New()
	if len(cfg.Pipelines) > 0 {
		return validate.StructExcept(cfg, "Source")
	}
	return validate.Struct(cfg)
}

func normalizePipelineSections(cfg *Config) error {
	if err := normalizeAfterReply(cfg); err != nil {
		return err
	}
	if err := normalizeOnFailure(cfg); err != nil {
		return err
	}
	if err := cfg.OnFailure.Validate(); err != nil {
		return err
	}
	return cfg.Deduplication.Normalize()
}

func validateRawPipelineShape(raw map[string]any) error {
	for key, value := range raw {
		if !strings.EqualFold(key, "pipelines") {
			continue
		}
		pipelines, ok := value.([]any)
		if !ok || len(pipelines) == 0 {
			return fmt.Errorf("pipelines must be a non-empty list")
		}
		for rootKey := range raw {
			for _, forbidden := range []string{"source", "runners", "afterReply", "onFailure", "deduplication", "workspace"} {
				if strings.EqualFold(rootKey, forbidden) {
					return fmt.Errorf("pipelines cannot be combined with top-level %s", forbidden)
				}
			}
		}
	}
	return nil
}

func strictCoreDecode(k *kfn.Koanf) error {
	cfg := &Config{}
	return k.UnmarshalWithConf("", cfg, kfn.UnmarshalConf{Tag: configFormatYAML, DecoderConfig: &mapstructure.DecoderConfig{
		WeaklyTypedInput: true,
		ErrorUnused:      true,
		DecodeHook:       mapstructure.DecodeHookFuncType(coreKeyShapeHook),
	}})
}

// Let mapstructure walk the configured keys without decoding values that an
// environment override may replace. The final unmarshal uses Koanf's full hooks.
func coreKeyShapeHook(from, to reflect.Type, data any) (any, error) {
	for to.Kind() == reflect.Pointer {
		to = to.Elem()
	}
	switch to.Kind() {
	case reflect.Struct:
		if from.Kind() == reflect.Map {
			return data, nil
		}
	case reflect.Map:
		if from.Kind() == reflect.Map || from.Kind() == reflect.Slice {
			return data, nil
		}
	case reflect.Slice:
		// Weak decoding also accepts a single element in place of a list.
		return data, nil
	case reflect.String:
		// Map keys must be preserved while walking typed maps such as service grants.
		if from.Kind() == reflect.String {
			return data, nil
		}
	}
	return nil, nil
}

func loadEnv(k *kfn.Koanf) error {
	const prefix = "EB_"
	if err := validatePipelineEnvIndices(k, prefix); err != nil {
		return err
	}
	if err := loadEnvPrefix(k, prefix); err != nil {
		return err
	}

	if pipelines, ok := k.Get("pipelines").([]any); ok {
		for i, pipeline := range pipelines {
			pipelineMap, ok := mapValue(pipeline)
			if !ok {
				continue
			}
			pipelineK := kfn.New(".")
			for key, value := range pipelineMap {
				if err := pipelineK.Set(key, value); err != nil {
					return fmt.Errorf("failed to prepare pipeline environment overrides: %w", err)
				}
			}
			if err := loadEnvPrefix(pipelineK, fmt.Sprintf("EB_PIPELINES__%d__", i)); err != nil {
				return err
			}
			pipelines[i] = pipelineK.Raw()
		}
		if err := k.Set("pipelines", pipelines); err != nil {
			return fmt.Errorf("failed to apply pipeline environment variables: %w", err)
		}
	}
	return nil
}

func loadEnvPrefix(k *kfn.Koanf, prefix string) error {
	runnerK := kfn.New(".")
	if err := runnerK.Load(kenv.Provider("EB_", ".", func(s string) string {
		if !strings.HasPrefix(strings.ToUpper(s), strings.ToUpper(prefix)) {
			return ""
		}
		if !isIndexedRunnerEnvKey(s, prefix) {
			return ""
		}
		return existingPath(k, normalizeEnvKey(s, prefix))
	}), nil); err != nil {
		return fmt.Errorf("failed to read runner environment variables: %w", err)
	}

	if err := k.Load(kenv.Provider("EB_", ".", func(s string) string {
		if !strings.HasPrefix(strings.ToUpper(s), strings.ToUpper(prefix)) {
			return ""
		}
		name := trimEnvPrefix(s, prefix)
		if isIndexedRunnerEnvKey(s, prefix) || strings.HasPrefix(strings.ToUpper(name), "PIPELINES__") {
			return ""
		}
		return existingPath(k, normalizeEnvKey(s, prefix))
	}), nil); err != nil {
		return fmt.Errorf("failed to load environment variables: %w", err)
	}
	return applyIndexedRunnerEnvOverrides(k, runnerK)
}

func applyIndexedRunnerEnvOverrides(k, runnerK *kfn.Koanf) error {
	for _, list := range indexedRunnerLists {
		// Resolve the path as the lower-case env keys were resolved, so both lookups match.
		path := existingPath(k, strings.ToLower(list.path))
		rawOverrides := runnerK.Get(path)
		if rawOverrides == nil {
			continue
		}
		overrides, ok := rawOverrides.(map[string]any)
		if !ok {
			return fmt.Errorf("failed to apply runner environment variables: expected indexed runner overrides")
		}
		if err := applyRunnerEnvOverrides(k, path, overrides); err != nil {
			return fmt.Errorf("failed to apply runner environment variables: %w", err)
		}
	}
	return nil
}

func existingPath(k *kfn.Koanf, path string) string {
	parts := strings.Split(path, ".")
	current := any(k.Raw())
	resolved := make([]string, 0, len(parts))
	for _, part := range parts {
		if values, ok := mapValue(current); ok {
			part = existingKey(values, part)
			current = values[part]
		} else if array, ok := current.([]any); ok {
			index, err := strconv.Atoi(part)
			if err == nil && index >= 0 && index < len(array) {
				current = array[index]
			} else {
				current = nil
			}
		} else {
			current = nil
		}
		resolved = append(resolved, part)
	}
	return strings.Join(resolved, ".")
}

func existingKey(values map[string]any, key string) string {
	if _, ok := values[key]; ok {
		return key
	}
	match := key
	for existing := range values {
		if strings.EqualFold(existing, key) {
			if match != key {
				return key
			}
			match = existing
		}
	}
	return match
}

func mapValue(value any) (map[string]any, bool) {
	result, ok := value.(map[string]any)
	return result, ok
}

// indexedRunnerLists maps the upper-case environment name of each runner list
// that accepts indexed overrides, such as EB_RUNNERS__0__OPTIONS__SUBJECT, to
// its configuration path.
var indexedRunnerLists = []struct{ envName, path string }{
	{envName: "RUNNERS__", path: "runners"},
	{envName: "ONFAILURE__RUNNERS__", path: "onFailure.runners"},
}

func isIndexedRunnerEnvKey(key, prefix string) bool {
	name := strings.ToUpper(trimEnvPrefix(key, prefix))
	for _, list := range indexedRunnerLists {
		if strings.HasPrefix(name, list.envName) {
			return true
		}
	}
	return false
}

func normalizeEnvKey(key, prefix string) string {
	key = trimEnvPrefix(key, prefix)
	parts := strings.Split(key, "__")
	if len(parts) == 3 && strings.EqualFold(parts[0], "TELEMETRY") && strings.EqualFold(parts[1], "METRICS") {
		// These config fields use camelCase tags. Keep the environment key aligned
		// with the file key so Koanf replaces the existing value during merge.
		camelCaseMetricKeys := map[string]string{
			"SERVICENAME":     "serviceName",
			"EXPORTINTERVAL":  "exportInterval",
			"EXPORTTIMEOUT":   "exportTimeout",
			"SHUTDOWNTIMEOUT": "shutdownTimeout",
		}
		if field, ok := camelCaseMetricKeys[strings.ToUpper(parts[2])]; ok {
			return "telemetry.metrics." + field
		}
	}
	if len(parts) == 3 && strings.EqualFold(parts[0], "TELEMETRY") && strings.EqualFold(parts[1], "TRACES") {
		camelCaseTraceKeys := map[string]string{
			"SERVICENAME":     "serviceName",
			"SAMPLINGRATIO":   "samplingRatio",
			"SHUTDOWNTIMEOUT": "shutdownTimeout",
		}
		if field, ok := camelCaseTraceKeys[strings.ToUpper(parts[2])]; ok {
			return "telemetry.traces." + field
		}
	}
	if len(parts) == 2 && strings.EqualFold(parts[0], "SOURCE") && strings.EqualFold(parts[1], "TRUSTTRACECONTEXT") {
		return "source.trustTraceContext"
	}
	if len(parts) == 2 && strings.EqualFold(parts[0], "WORKSPACE") && strings.EqualFold(parts[1], "TEMPDIR") {
		return "workspace.tempDir"
	}
	if len(parts) == 2 && strings.EqualFold(parts[0], "DASHBOARD") {
		camelCaseDashboardKeys := map[string]string{
			"ALLOWEDHOSTS":    "allowedHosts",
			"DATABASEPATH":    "databasePath",
			"MAXSTORAGEBYTES": "maxStorageBytes",
			"MAXOUTPUTBYTES":  "maxOutputBytes",
			"METRICSWINDOW":   "metricsWindow",
			"SAMPLEINTERVAL":  "sampleInterval",
		}
		if field, ok := camelCaseDashboardKeys[strings.ToUpper(parts[1])]; ok {
			return "dashboard." + field
		}
	}
	return strings.ReplaceAll(strings.ToLower(key), "__", ".")
}

func trimEnvPrefix(key, prefix string) string {
	if len(key) >= len(prefix) && strings.EqualFold(key[:len(prefix)], prefix) {
		return key[len(prefix):]
	}
	return key
}

func validatePipelineEnvIndices(k *kfn.Koanf, prefix string) error {
	var pipelines []any
	if configured, ok := k.Get("pipelines").([]any); ok {
		pipelines = configured
	}
	for _, entry := range os.Environ() {
		key, _, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(strings.ToUpper(key), strings.ToUpper(prefix+"PIPELINES__")) {
			continue
		}
		parts := strings.Split(strings.TrimPrefix(strings.ToUpper(key), strings.ToUpper(prefix+"PIPELINES__")), "__")
		index, err := strconv.Atoi(parts[0])
		if err != nil || index < 0 {
			return fmt.Errorf("invalid pipeline index %q", parts[0])
		}
		if len(pipelines) == 0 {
			return fmt.Errorf("pipeline environment overrides require a configured pipelines list")
		}
		if index >= len(pipelines) {
			return fmt.Errorf("pipeline index %d out of range (%d configured pipelines)", index, len(pipelines))
		}
	}
	return nil
}

func applyRunnerEnvOverrides(k *kfn.Koanf, path string, overrides map[string]any) error {
	runners, ok := k.Get(path).([]any)
	if !ok {
		return fmt.Errorf("indexed runner overrides require a configured %s list", path)
	}

	indices := make([]string, 0, len(overrides))
	for index := range overrides {
		indices = append(indices, index)
	}
	sort.Strings(indices)

	for _, indexText := range indices {
		index, err := strconv.Atoi(indexText)
		if err != nil || index < 0 {
			return fmt.Errorf("invalid runner index %q", indexText)
		}
		if index >= len(runners) {
			return fmt.Errorf("runner index %d out of range (%d configured runners)", index, len(runners))
		}

		runner, ok := runners[index].(map[string]any)
		if !ok {
			return fmt.Errorf("configured runner at index %d is not an object", index)
		}
		override, ok := overrides[indexText].(map[string]any)
		if !ok {
			return fmt.Errorf("runner override at index %d must be an object", index)
		}
		mergeRunnerConfig(runner, override)
	}

	if err := k.Set(path, runners); err != nil {
		return fmt.Errorf("failed to store runner environment overrides: %w", err)
	}
	return nil
}

func mergeRunnerConfig(dst, src map[string]any) {
	for key, value := range src {
		dstKey := existingKey(dst, key)
		srcMap, srcIsMap := value.(map[string]any)
		dstMap, dstIsMap := dst[dstKey].(map[string]any)
		if srcIsMap && dstIsMap {
			mergeRunnerConfig(dstMap, srcMap)
			continue
		}
		dst[dstKey] = value
	}
}

type UnsupportedExtensionError struct {
	Extension string
}

func (e *UnsupportedExtensionError) Error() string {
	return "unsupported config file extension: " + e.Extension
}

// normalizeOnFailure rejects a negative timeout and applies the default for an unset one.
func normalizeOnFailure(cfg *Config) error {
	o := cfg.OnFailure
	if o == nil {
		return nil
	}
	if o.Timeout < 0 {
		return fmt.Errorf("onFailure.timeout cannot be negative")
	}
	if o.Timeout == 0 {
		o.Timeout = DefaultOnFailureTimeout
	}
	return nil
}

func normalizeAfterReply(cfg *Config) error {
	a := cfg.AfterReply
	if a == nil {
		return nil
	}
	if a.Workers < 0 || a.QueueSize < 0 || a.Timeout < 0 || a.DrainTimeout < 0 {
		return fmt.Errorf("afterReply values cannot be negative")
	}
	if a.Workers == 0 {
		a.Workers = 1
	}
	if a.QueueSize == 0 {
		a.QueueSize = 100
	}
	if a.Timeout == 0 {
		a.Timeout = 30 * time.Second
	}
	if a.DrainTimeout == 0 {
		a.DrainTimeout = 10 * time.Second
	}
	return nil
}

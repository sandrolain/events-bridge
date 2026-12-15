package utils

import (
	"fmt"
	"os"
	"path/filepath"
	goplugin "plugin"
	"strings"

	"github.com/creasty/defaults"
	"github.com/go-playground/validator/v10"
	"github.com/go-viper/mapstructure/v2"
)

// ConnectorPluginPath returns the absolute path of a connector plugin next to the executable.
func ConnectorPluginPath(connectorType string) (string, error) {
	exePath, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("failed to get executable path: %w", err)
	}
	return filepath.Join(filepath.Dir(exePath), "connectors", strings.ToLower(connectorType)+".so"), nil
}

// checkPluginFile accepts only a regular file that is not writable by group or others, so that a
// plugin cannot be replaced by another local user between the configuration and the load.
func checkPluginFile(absPath string) error {
	info, err := os.Lstat(absPath)
	if err != nil {
		return fmt.Errorf("failed to open plugin: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("plugin %s is not a regular file", absPath)
	}
	if info.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("plugin %s is writable by group or others", absPath)
	}
	return nil
}

// LoadPluginAndConfig loads a plugin from an absolute path. Relative paths are rejected.
func LoadPluginAndConfig[R any](absPath string, method string, configMethod string, options map[string]any) (res R, err error) {
	if !filepath.IsAbs(absPath) {
		err = fmt.Errorf("plugin path must be absolute: %q", absPath)
		return
	}
	if e := checkPluginFile(absPath); e != nil {
		err = e
		return
	}

	p, e := goplugin.Open(absPath)
	if e != nil {
		err = fmt.Errorf("failed to open plugin: %w", e)
		return
	}

	configSym, e := p.Lookup(configMethod)
	if e != nil {
		err = fmt.Errorf("failed to find config constructor for %s: %w", configMethod, e)
		return
	}

	configConstr, ok := configSym.(NewConfigMethodFunc)
	if !ok {
		err = fmt.Errorf("plugin has invalid signature for %s", configMethod)
		return
	}

	config := configConstr()

	sym, err := p.Lookup(method)
	if err != nil {
		return res, fmt.Errorf("failed to find constructor for %s: %w", method, err)
	}

	err = ParseConfig(options, config)
	if err != nil {
		return res, fmt.Errorf("failed to parse config for %s: %w", method, err)
	}

	constr, ok := sym.(NewConstructorMethodFunc[R])
	if !ok {
		return res, fmt.Errorf("plugin has invalid signature for %s", method)
	}

	res, err = constr(config)
	return
}

type NewConfigMethodFunc = func() any
type NewConstructorMethodFunc[R any] = func(any) (R, error)

func ParseConfig(opts map[string]any, res any) (err error) {
	if e := defaults.Set(res); e != nil {
		err = fmt.Errorf("failed to set default values: %w", e)
		return
	}

	decoderConfig := &mapstructure.DecoderConfig{
		Metadata:         nil,
		Result:           res,
		WeaklyTypedInput: true,
		TagName:          "mapstructure",
		DecodeHook: mapstructure.ComposeDecodeHookFunc(
			mapstructure.StringToTimeDurationHookFunc(),
		),
	}

	decoder, e := mapstructure.NewDecoder(decoderConfig)
	if e != nil {
		err = fmt.Errorf("failed to create decoder: %w", e)
		return
	}

	if e := decoder.Decode(opts); e != nil {
		err = fmt.Errorf("failed to decode options: %w", e)
		return
	}

	if e := validator.New().Struct(res); e != nil {
		err = fmt.Errorf("failed to validate config: %w", e)
		return
	}

	return
}

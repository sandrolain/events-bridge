package utils

import (
	"fmt"
	"os"
	"path/filepath"
	goplugin "plugin"
	"reflect"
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

// LoadPluginConfig verifies the plugin and decodes its options without invoking the component constructor.
func LoadPluginConfig[R any](absPath string, method string, configMethod string, options map[string]any) (any, NewConstructorMethodFunc[R], error) {
	if !filepath.IsAbs(absPath) {
		return nil, nil, fmt.Errorf("plugin path must be absolute: %q", absPath)
	}
	if err := VerifyPluginFile(absPath, false, ""); err != nil {
		return nil, nil, err
	}
	p, err := goplugin.Open(absPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open plugin: %w", err)
	}
	configSym, err := p.Lookup(configMethod)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find config constructor for %s: %w", configMethod, err)
	}
	configConstr, ok := configSym.(NewConfigMethodFunc)
	if !ok {
		return nil, nil, fmt.Errorf("plugin has invalid signature for %s", configMethod)
	}
	config := configConstr()
	sym, err := p.Lookup(method)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find constructor for %s: %w", method, err)
	}
	if err := ParseConfig(options, config); err != nil {
		return nil, nil, fmt.Errorf("failed to parse config for %s: %w", method, err)
	}
	constr, ok := sym.(NewConstructorMethodFunc[R])
	if !ok {
		return nil, nil, fmt.Errorf("plugin has invalid signature for %s", method)
	}
	return config, constr, nil
}

// LoadPluginAndConfig loads and constructs a plugin from an absolute path.
func LoadPluginAndConfig[R any](absPath string, method string, configMethod string, options map[string]any) (R, error) {
	config, constr, err := LoadPluginConfig[R](absPath, method, configMethod, options)
	if err != nil {
		var zero R
		return zero, err
	}
	return constr(config)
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
		ErrorUnused:      true,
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

	if e := refuseBlocksNotEnabled(opts, res); e != nil {
		return e
	}

	if initializer, ok := res.(interface{ ValidateDecodedOptions(map[string]any) error }); ok {
		if e := initializer.ValidateDecodedOptions(opts); e != nil {
			return e
		}
	}

	if e := validator.New().Struct(res); e != nil {
		err = fmt.Errorf("failed to validate config: %w", e)
		return
	}

	return
}

// refuseBlocksNotEnabled returns an error when an options block, such as tls, jwt or auth, is
// configured without enabled: true. The block would have no effect, and the connector would run
// without the protection that the configuration describes.
func refuseBlocksNotEnabled(opts map[string]any, res any) error {
	config := reflect.Indirect(reflect.ValueOf(res))
	if config.Kind() != reflect.Struct {
		return nil
	}
	for i := range config.NumField() {
		field := config.Field(i)
		name, _, _ := strings.Cut(config.Type().Field(i).Tag.Get("mapstructure"), ",")
		if name == "" || !config.Type().Field(i).IsExported() {
			continue
		}
		if field.Kind() != reflect.Pointer {
			field = field.Addr()
		}
		block, ok := field.Interface().(interface{ IsEnabled() bool })
		if !ok || field.IsNil() || block.IsEnabled() {
			continue
		}
		for key, value := range opts {
			if strings.EqualFold(key, name) && hasSettings(value) {
				return fmt.Errorf("%s is configured but not enabled: set %s.enabled to true, or remove %s", name, name, name)
			}
		}
	}
	return nil
}

// hasSettings reports whether a decoded block sets a value other than enabled.
func hasSettings(block any) bool {
	value := reflect.ValueOf(block)
	if value.Kind() != reflect.Map {
		return false
	}
	for _, key := range value.MapKeys() {
		setting := reflect.ValueOf(value.MapIndex(key).Interface())
		if strings.EqualFold(fmt.Sprint(key.Interface()), "enabled") || !setting.IsValid() || setting.IsZero() {
			continue
		}
		if kind := setting.Kind(); (kind == reflect.Slice || kind == reflect.Map) && setting.Len() == 0 {
			continue
		}
		return true
	}
	return false
}

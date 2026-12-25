package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/sandrolain/events-bridge/src/connectors"
)

// DefaultOnFailureTimeout bounds one failure delivery when onFailure.timeout is zero or omitted.
const DefaultOnFailureTimeout = 30 * time.Second

// EffectiveTimeout returns the delivery timeout, applying the default when it is unset. It is
// nil-safe and also covers configurations built in code without loader defaults.
func (c *OnFailureConfig) EffectiveTimeout() time.Duration {
	if c == nil || c.Timeout <= 0 {
		return DefaultOnFailureTimeout
	}
	return c.Timeout
}

// onFailureRunnerKeys lists the keys an onFailure runner entry may set.
var onFailureRunnerKeys = map[string]bool{
	"type": true, "options": true, "retry": true, "services": true, "captureLogs": true,
}

// onFailureRejectedKeys lists runner keys that an onFailure entry must not set,
// because they would drop or re-route the failed record.
var onFailureRejectedKeys = map[string]bool{
	"ifExpr": true, "filterExpr": true, "route": true, "routines": true, "onError": true,
}

// Validate checks the destination restrictions for both decoded and programmatic configurations.
// It reports every invalid runner, not only the first one.
func (c *OnFailureConfig) Validate() error {
	if c == nil {
		return nil
	}
	if c.Timeout < 0 {
		return fmt.Errorf("onFailure.timeout cannot be negative")
	}
	if len(c.Runners) == 0 {
		return fmt.Errorf("onFailure.runners must contain at least one runner")
	}
	validate := validator.New()
	var errs []error
	for i, runner := range c.Runners {
		if err := validateOnFailureRunner(validate, i, runner); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func validateOnFailureRunner(validate *validator.Validate, index int, runner connectors.RunnerConfig) error {
	if runner.IfExpr != "" || runner.FilterExpr != "" || runner.Route != nil || runner.Routines != 0 || runner.OnError != "" {
		return fmt.Errorf("onFailure runner %d cannot set ifExpr, filterExpr, route, routines or onError", index)
	}
	if runner.Type == "pass" {
		return fmt.Errorf("onFailure runner %d cannot use type pass", index)
	}
	if err := validate.Struct(runner); err != nil {
		return fmt.Errorf("onFailure runner %d: %w", index, err)
	}
	return nil
}

// checkOnFailureKeys inspects the merged configuration before decoding. Decoding
// cannot tell an omitted key from an explicit zero value, so a written but empty
// onError or routines would otherwise pass unnoticed. Keys are matched without
// regard to case, as the decoder does.
func checkOnFailureKeys(core map[string]any) error {
	for key, value := range core {
		if strings.EqualFold(key, "onFailure") {
			return checkOnFailureSection(value)
		}
		if strings.EqualFold(key, "pipelines") {
			if err := forEachRawPipelineSection(value, "onFailure", checkOnFailureSection); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkOnFailureSection(value any) error {
	section, ok := value.(map[string]any)
	if !ok {
		return fmt.Errorf("onFailure must be an object with a runners list")
	}
	for key, value := range section {
		if strings.EqualFold(key, "timeout") {
			continue
		}
		if !strings.EqualFold(key, "runners") {
			return fmt.Errorf("onFailure contains invalid key %q", key)
		}
		runners, ok := value.([]any)
		if !ok {
			return fmt.Errorf("onFailure.runners must be a list")
		}
		for i, runner := range runners {
			if err := checkOnFailureRunnerKeys(i, runner); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkOnFailureRunnerKeys(index int, value any) error {
	runner, ok := value.(map[string]any)
	if !ok {
		return fmt.Errorf("onFailure runner %d must be an object", index)
	}
	for key := range runner {
		if matchesKey(onFailureRunnerKeys, key) {
			continue
		}
		if matchesKey(onFailureRejectedKeys, key) {
			return fmt.Errorf("onFailure runner %d cannot set %q", index, key)
		}
		return fmt.Errorf("onFailure runner %d contains invalid key %q", index, key)
	}
	return nil
}

// matchesKey reports whether key names an entry of allowed, ignoring case.
func matchesKey(allowed map[string]bool, key string) bool {
	for name := range allowed {
		if strings.EqualFold(name, key) {
			return true
		}
	}
	return false
}

package config

import (
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/stretchr/testify/require"
)

const onFailureHTTPRunner = "  - type: http\n    options:\n      url: http://127.0.0.1:1\n"

func onFailureContent(section string) string {
	return "source:\n  type: cli\nonFailure:\n" + section
}

func TestOnFailureDecodesAllowedRunnerKeys(t *testing.T) {
	content := `source:
  type: cli
services:
  - name: cache
    type: redis
onFailure:
  runners:
    - type: http
      captureLogs: true
      options:
        url: http://127.0.0.1:1
      retry:
        maxAttempts: 3
        initialDelay: 1s
      services:
        store:
          ref: cache
          operations: [get]
`
	cfg, err := loadConfigContent(content, "yaml")
	require.NoError(t, err)
	require.NotNil(t, cfg.OnFailure)
	require.Len(t, cfg.OnFailure.Runners, 1)
	runner := cfg.OnFailure.Runners[0]
	require.Equal(t, "http", runner.Type)
	require.True(t, runner.CaptureLogs)
	require.Equal(t, "http://127.0.0.1:1", runner.Options["url"])
	require.Equal(t, 3, runner.Retry.MaxAttempts)
	require.Equal(t, []string{"get"}, runner.Services["store"].Operations)
	require.Equal(t, "cache", runner.Services["store"].Ref)
}

func TestOnFailureAbsentLeavesConfigUnset(t *testing.T) {
	cfg, err := loadConfigContent("source:\n  type: cli\n", "yaml")
	require.NoError(t, err)
	require.Nil(t, cfg.OnFailure)
}

func TestOnFailureAcceptsJSON(t *testing.T) {
	cfg, err := loadConfigContent(`{"source":{"type":"cli"},"onFailure":{"runners":[{"type":"http","options":{"url":"http://127.0.0.1:1"}}]}}`, "json")
	require.NoError(t, err)
	require.Len(t, cfg.OnFailure.Runners, 1)
}

func TestOnFailureRejectsUnknownKeys(t *testing.T) {
	for _, tc := range []struct {
		name, content, want string
	}{
		{name: "section", content: onFailureContent("  runners:\n" + onFailureHTTPRunner + "  strayKey: true\n"), want: "strayKey"},
		{name: "runner", content: onFailureContent("  runners:\n  - type: http\n    bogusKey: true\n"), want: "bogusKey"},
		{name: "grant", content: onFailureContent("  runners:\n  - type: http\n    services:\n      cache:\n        unknownGrant: true\n"), want: "unknownGrant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadConfigContent(tc.content, "yaml")
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestOnFailureRejectsRoutingAndSilentDropKeys(t *testing.T) {
	for _, tc := range []struct {
		name, runner, want string
	}{
		{name: "ifExpr", runner: "    ifExpr: 'true'\n", want: `"ifExpr"`},
		{name: "filterExpr", runner: "    filterExpr: 'true'\n", want: `"filterExpr"`},
		{name: "route", runner: "    route:\n      metadata:\n        http.path: /a\n", want: `"route"`},
		{name: "routines zero", runner: "    routines: 0\n", want: `"routines"`},
		{name: "onError empty", runner: "    onError: \"\"\n", want: `"onError"`},
		{name: "onError continue", runner: "    onError: continue\n", want: `"onError"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := onFailureContent("  runners:\n  - type: http\n" + tc.runner)
			_, err := loadConfigContent(content, "yaml")
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestOnFailureRejectsPassRunner(t *testing.T) {
	_, err := loadConfigContent(onFailureContent("  runners:\n  - type: pass\n"), "yaml")
	require.ErrorContains(t, err, "cannot use type pass")
}

func TestOnFailureRequiresAtLeastOneRunner(t *testing.T) {
	for _, section := range []string{
		"  runners: []\n",
		"  runners:\n",
		"  {}\n",
		"\n",
	} {
		_, err := loadConfigContent(onFailureContent(section), "yaml")
		require.Error(t, err, section)
	}
	_, err := loadConfigContent(onFailureContent("  runners: []\n"), "yaml")
	require.ErrorContains(t, err, "at least one runner")
	_, err = loadConfigContent("source:\n  type: cli\nonFailure:\n", "yaml")
	require.ErrorContains(t, err, "onFailure must be an object")
}

func TestOnFailureValidateProgrammaticConfig(t *testing.T) {
	var none *OnFailureConfig
	require.NoError(t, none.Validate())
	require.Error(t, (&OnFailureConfig{}).Validate())

	err := (&OnFailureConfig{Runners: []connectors.RunnerConfig{
		{Type: "pass"},
		{Type: "http", OnError: "continue"},
	}}).Validate()
	require.ErrorContains(t, err, "onFailure runner 0 cannot use type pass")
	require.ErrorContains(t, err, "onFailure runner 1 cannot set ifExpr")
}

func TestOnFailureEnvironmentOverridesIndexedRunner(t *testing.T) {
	t.Setenv("EB_ONFAILURE__RUNNERS__0__OPTIONS__URL", "http://127.0.0.1:2")
	content := `source:
  type: cli
OnFailure:
  Runners:
    - type: http
      options:
        Url: http://127.0.0.1:1
`
	cfg, err := loadConfigContent(content, "yaml")
	require.NoError(t, err)
	require.Equal(t, "http://127.0.0.1:2", cfg.OnFailure.Runners[0].Options["Url"])
}

func TestOnFailureEnvironmentOverrideRejectsRoutingKey(t *testing.T) {
	t.Setenv("EB_ONFAILURE__RUNNERS__0__IFEXPR", "true")
	content := onFailureContent("  runners:\n" + onFailureHTTPRunner)
	_, err := loadConfigContent(content, "yaml")
	require.ErrorContains(t, err, "ifexpr")
}

func TestOnFailureEnvironmentOverrideRequiresConfiguredList(t *testing.T) {
	t.Setenv("EB_ONFAILURE__RUNNERS__0__OPTIONS__URL", "http://127.0.0.1:2")
	_, err := loadConfigContent("source:\n  type: cli\n", "yaml")
	require.ErrorContains(t, err, "onfailure.runners list")

	t.Setenv("EB_ONFAILURE__RUNNERS__3__OPTIONS__URL", "http://127.0.0.1:2")
	_, err = loadConfigContent(onFailureContent("  runners:\n"+onFailureHTTPRunner), "yaml")
	require.ErrorContains(t, err, "runner index 3")
}

func TestOnFailureRunnerEnvironmentOverridesStillApply(t *testing.T) {
	t.Setenv("EB_RUNNERS__0__OPTIONS__URL", "http://127.0.0.1:3")
	content := "source:\n  type: cli\nrunners:\n" + onFailureHTTPRunner + "onFailure:\n  runners:\n" + onFailureHTTPRunner
	cfg, err := loadConfigContent(content, "yaml")
	require.NoError(t, err)
	require.Equal(t, "http://127.0.0.1:3", cfg.Runners[0].Options["url"])
	require.Equal(t, "http://127.0.0.1:1", cfg.OnFailure.Runners[0].Options["url"])
}

func TestOnFailureTimeoutDefaultsWhenOmitted(t *testing.T) {
	cfg, err := loadConfigContent(onFailureContent("  runners:\n"+onFailureHTTPRunner), "yaml")
	require.NoError(t, err)
	require.Equal(t, DefaultOnFailureTimeout, cfg.OnFailure.Timeout)
	require.Equal(t, 30*time.Second, cfg.OnFailure.EffectiveTimeout())
}

func TestOnFailureTimeoutParsesInYAMLAndJSON(t *testing.T) {
	for _, input := range []struct{ format, content string }{
		{"yaml", onFailureContent("  timeout: 5s\n  runners:\n" + onFailureHTTPRunner)},
		{"json", `{"source":{"type":"cli"},"onFailure":{"timeout":"5s","runners":[{"type":"http","options":{"url":"http://127.0.0.1:1"}}]}}`},
	} {
		t.Run(input.format, func(t *testing.T) {
			cfg, err := loadConfigContent(input.content, input.format)
			require.NoError(t, err)
			require.Equal(t, 5*time.Second, cfg.OnFailure.Timeout)
		})
	}
}

func TestOnFailureTimeoutEnvironmentOverride(t *testing.T) {
	t.Setenv("EB_ONFAILURE__TIMEOUT", "7s")
	cfg, err := loadConfigContent(onFailureContent("  runners:\n"+onFailureHTTPRunner), "yaml")
	require.NoError(t, err)
	require.Equal(t, 7*time.Second, cfg.OnFailure.Timeout)
}

func TestOnFailureTimeoutNegativeIsRejected(t *testing.T) {
	_, err := loadConfigContent(onFailureContent("  timeout: -1s\n  runners:\n"+onFailureHTTPRunner), "yaml")
	require.ErrorContains(t, err, "onFailure.timeout cannot be negative")

	err = (&OnFailureConfig{Timeout: -time.Second, Runners: []connectors.RunnerConfig{{Type: "http"}}}).Validate()
	require.ErrorContains(t, err, "onFailure.timeout cannot be negative")
}

func TestOnFailureTimeoutProgrammaticZeroUsesDefault(t *testing.T) {
	var none *OnFailureConfig
	require.Equal(t, DefaultOnFailureTimeout, none.EffectiveTimeout())
	require.Equal(t, DefaultOnFailureTimeout, (&OnFailureConfig{}).EffectiveTimeout())
	require.Equal(t, 2*time.Second, (&OnFailureConfig{Timeout: 2 * time.Second}).EffectiveTimeout())
}

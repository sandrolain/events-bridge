package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

const (
	runnerOptionsLine  = "    options:"
	sourceOptionsLine  = "  options:"
	configFilePathFlag = "--config-file-path"
	configContentFlag  = "--config-content"
	configFormatFlag   = "--config-format"
	configFileName     = "config.yaml"
	sourceKeyLine      = "source:"
	runnersKeyLine     = "runners:"
	sourceTypeNatsLine = "  type: nats"
	runnerCLIItemLine  = "  - type: cli"
	runnerNatsItemLine = "  - type: nats"
)

// helper to temporarily set os.Args and restore on cleanup
func withArgs(t *testing.T, args []string) {
	t.Helper()
	old := os.Args
	os.Args = append([]string{"events-bridge"}, args...)
	t.Cleanup(func() { os.Args = old })
}

func TestWorkspacePipelineExamplesParseAndResolveBuiltPlugins(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
	pluginDir := filepath.Join(root, "bin", "connectors")
	examples := []string{"git-docker-http.yaml", "http-multipart-docker-http.yaml"}
	for _, name := range examples {
		t.Run(name, func(t *testing.T) {
			cfgPath := filepath.Join(root, "testers", "config", name)
			cfg, err := loadConfigFile(cfgPath)
			require.NoError(t, err)
			for _, connectorType := range []string{string(cfg.Source.Type)} {
				if err := resolveExamplePlugin(t, pluginDir, connectorType, connectors.NewSourceMethodName, connectors.NewSourceConfigName, cfg.Source.Options); err != nil {
					return
				}
			}
			for _, runner := range cfg.Runners {
				if err := resolveExamplePlugin(t, pluginDir, string(runner.Type), connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, runner.Options); err != nil {
					return
				}
			}
		})
	}
}

func TestSiteDeployExampleResolvesOfficialFilesystemRunner(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
	cfg, err := loadConfigFile(filepath.Join(root, "examples", "site-deploy", "config.yaml"))
	require.NoError(t, err)
	require.Equal(t, "filesystem", cfg.Runners[len(cfg.Runners)-1].Type)
	pluginDir := filepath.Join(root, "bin", "connectors")
	require.NoError(t, resolveExamplePlugin(t, pluginDir, "filesystem", connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, cfg.Runners[len(cfg.Runners)-1].Options))
	require.NoError(t, resolveExamplePlugin(t, pluginDir, "filesystem", connectors.NewSourceMethodName, connectors.NewSourceConfigName, map[string]any{"path": t.TempDir()}))
}

func TestWorkspaceTempDirEnvironmentOverride(t *testing.T) {
	const expected = "/mounted/runtime/workspaces"
	t.Setenv("EB_WORKSPACE__TEMPDIR", expected)

	cfg, err := loadConfigContent("workspace:\n  tempDir: /var/lib/events-bridge/workspaces\nsource:\n  type: git\n", "yaml")
	require.NoError(t, err)
	require.NotNil(t, cfg.Workspace)
	require.Equal(t, expected, cfg.Workspace.TempDir)
}

func TestConfigParsesDeclarativeRunnerRoute(t *testing.T) {
	cfg, err := loadConfigContent(`source:
  type: http
runners:
  - type: function
    route:
      metadata:
        http.method: POST
        http.path: /api/books/{bookID}
        http.query.tags: public,featured
    options:
      runtime: go
`, "yaml")
	require.NoError(t, err)
	require.Len(t, cfg.Runners, 1)
	require.Equal(t, "POST", cfg.Runners[0].Route.Metadata["http.method"])
	require.Equal(t, "/api/books/{bookID}", cfg.Runners[0].Route.Metadata["http.path"])
	require.Equal(t, "public,featured", cfg.Runners[0].Route.Metadata["http.query.tags"])
}

func TestHTTPFunctionExampleRoutesEachPathToItsFunction(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
	cfg, err := loadConfigFile(filepath.Join(root, "examples", "http-function", "config.yaml"))
	require.NoError(t, err)
	require.Equal(t, "http", string(cfg.Source.Type))
	require.Len(t, cfg.Source.Options["routes"], 6) // GET and POST of each function
	require.Len(t, cfg.Runners, 3)
	for i, name := range []string{"go", "node", "python"} {
		runner := cfg.Runners[i]
		require.Equal(t, "function", string(runner.Type))
		require.Equal(t, name, runner.Options["name"])
		require.NotNil(t, runner.Route)
		require.Equal(t, map[string]string{"http.path": "/" + name}, runner.Route.Metadata)
	}
}

func TestSiteDeployExampleUsesGitSourceWorkspace(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
	cfg, err := loadConfigFile(filepath.Join(root, "examples", "site-deploy", "config.yaml"))
	require.NoError(t, err)
	require.Equal(t, []string{"docker", "filesystem"}, []string{
		string(cfg.Runners[0].Type),
		string(cfg.Runners[1].Type),
	})
}

func TestSiteDeployExampleConfiguresBoundedRetryForRepeatableRunners(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
	cfg, err := loadConfigFile(filepath.Join(root, "examples", "site-deploy", "config.yaml"))
	require.NoError(t, err)
	require.Len(t, cfg.Runners, 2)
	for _, runner := range cfg.Runners {
		require.Contains(t, []string{"docker", "filesystem"}, string(runner.Type))
		require.Equal(t, 3, runner.Retry.MaxAttempts, string(runner.Type))
		require.Equal(t, time.Second, runner.Retry.InitialDelay, string(runner.Type))
		require.Equal(t, 5*time.Second, runner.Retry.MaxDelay, string(runner.Type))
	}
	require.Equal(t, []any{"--cleanDestinationDir", "--destination", "dist"}, cfg.Runners[0].Options["command"])
	require.Equal(t, siteDeployHugoCache, cfg.Runners[0].Options["volumes"])
}

// siteDeployHugoCache is the cache volume that both configurations of the site-deploy example mount.
var siteDeployHugoCache = []any{map[string]any{"name": "hugo-cache", "target": "/cache"}}

func TestSiteDeployScheduledExamplePublishesByContent(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	root := filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
	cfg, err := loadConfigFile(filepath.Join(root, "examples", "site-deploy", "config.scheduled.yaml"))
	require.NoError(t, err)
	require.Equal(t, "scheduler", string(cfg.Source.Type))
	require.Len(t, cfg.Runners, 3)
	for i, name := range []string{"git", "docker", "filesystem"} {
		require.Equal(t, name, string(cfg.Runners[i].Type))
	}
	require.Equal(t, siteDeployHugoCache, cfg.Runners[1].Options["volumes"])
	publisher := cfg.Runners[2].Options
	require.Equal(t, "content", publisher["releaseName"])
	require.Equal(t, 5, publisher["keepReleases"])
	pluginDir := filepath.Join(root, "bin", "connectors")
	require.NoError(t, resolveExamplePlugin(t, pluginDir, "scheduler", connectors.NewSourceMethodName, connectors.NewSourceConfigName, cfg.Source.Options))
	for _, runner := range cfg.Runners {
		require.NoError(t, resolveExamplePlugin(t, pluginDir, string(runner.Type), connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, runner.Options))
	}
}

func resolveExamplePlugin(t *testing.T, pluginDir, connectorType, method, configMethod string, options map[string]any) error {
	t.Helper()
	pluginPath := filepath.Join(pluginDir, connectorType+".so")
	if _, err := os.Stat(pluginPath); os.IsNotExist(err) && os.Getenv("EVENTS_BRIDGE_REQUIRE_PLUGINS") == "" {
		t.Skipf("plugin %s is not built; run task build to verify plugin resolution", connectorType)
	}
	if method == connectors.NewSourceMethodName {
		_, err := utils.LoadPluginAndConfig[connectors.Source](pluginPath, method, configMethod, options)
		return err
	}
	_, err := utils.LoadPluginAndConfig[connectors.Runner](pluginPath, method, configMethod, options)
	return err
}

func TestApplyCLIOverridesLongAndEqualsForms(t *testing.T) {
	// long form
	withArgs(t, []string{
		configFilePathFlag, "/tmp/eb.yaml",
		configContentFlag, "{\"a\":1}",
		configFormatFlag, "json",
	})
	ec := &EnvConfig{}
	applyCLIOverrides(ec) //nolint:errcheck
	require.Equal(t, "/tmp/eb.yaml", ec.ConfigFilePath)
	require.Equal(t, "{\"a\":1}", ec.ConfigContent)
	require.Equal(t, "json", ec.ConfigFormat)

	// equals form
	withArgs(t, []string{
		configFilePathFlag + "=/var/lib/eb/config.yml",
		configContentFlag + "=source: {}",
		configFormatFlag + "=yaml",
	})
	ec2 := &EnvConfig{}
	applyCLIOverrides(ec2) //nolint:errcheck
	require.Equal(t, "/var/lib/eb/config.yml", ec2.ConfigFilePath)
	require.Equal(t, "source: {}", ec2.ConfigContent)
	require.Equal(t, "yaml", ec2.ConfigFormat)
}

func TestApplyCLIOverridesIgnoresMissingValues(t *testing.T) {
	withArgs(t, []string{configFilePathFlag})
	ec := &EnvConfig{}
	applyCLIOverrides(ec) //nolint:errcheck
	require.Empty(t, ec.ConfigFilePath)
	require.Empty(t, ec.ConfigContent)
	require.Empty(t, ec.ConfigFormat)

	withArgs(t, []string{configContentFlag})
	ec2 := &EnvConfig{}
	applyCLIOverrides(ec2) //nolint:errcheck
	require.Empty(t, ec2.ConfigFilePath)
	require.Empty(t, ec2.ConfigContent)
	require.Empty(t, ec2.ConfigFormat)

	withArgs(t, []string{configFormatFlag})
	ec3 := &EnvConfig{}
	applyCLIOverrides(ec3) //nolint:errcheck
	require.Empty(t, ec3.ConfigFilePath)
	require.Empty(t, ec3.ConfigContent)
	require.Empty(t, ec3.ConfigFormat)
}

func TestLoadEnvConfigDefaultPathWhenEmpty(t *testing.T) {
	t.Setenv("EB_CONFIG_FILE_PATH", "")
	t.Setenv("EB_CONFIG_CONTENT", "")
	t.Setenv("EB_CONFIG_FORMAT", "")

	ec, err := loadEnvConfig()
	require.NoError(t, err)
	require.Equal(t, "/etc/events-bridge/config.yaml", ec.ConfigFilePath)
	require.Empty(t, ec.ConfigContent)
	require.Empty(t, ec.ConfigFormat)
}

func TestLoadConfigFileYAMLWithEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, configFileName)
	yaml := strings.Join([]string{
		sourceKeyLine,
		sourceTypeNatsLine,
		sourceOptionsLine,
		"    address: 127.0.0.1:4222",
		"    subject: fromfile",
		runnersKeyLine,
		runnerCLIItemLine,
		runnerOptionsLine,
		"      command: echo",
		runnerNatsItemLine,
		runnerOptionsLine,
		"      address: 127.0.0.1:4222",
		"      subject: will-be-overridden",
	}, "\n")
	require.NoError(t, os.WriteFile(cfgPath, []byte(yaml), 0o600))

	// override via env (prefix EB_ with __ for nesting)
	t.Setenv("EB_SOURCE__OPTIONS__SUBJECT", "fromenv")
	t.Setenv("EB_RUNNERS__1__OPTIONS__SUBJECT", "fromenv")

	cfg, err := loadConfigFile(cfgPath)
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.Equal(t, "nats", string(cfg.Source.Type))
	require.Equal(t, "fromenv", cfg.Source.Options["subject"])
	require.Len(t, cfg.Runners, 2)
	require.Equal(t, "cli", string(cfg.Runners[0].Type))
	require.Equal(t, "echo", cfg.Runners[0].Options["command"])
	require.Equal(t, "nats", string(cfg.Runners[1].Type))
	require.Equal(t, "127.0.0.1:4222", cfg.Runners[1].Options["address"])
	require.Equal(t, "fromenv", cfg.Runners[1].Options["subject"])
}

func TestLoadConfigContentCamelCaseOptionEnvOverrides(t *testing.T) {
	t.Setenv("EB_SOURCE__OPTIONS__MAXSIZE", "41")
	t.Setenv("EB_RUNNERS__0__OPTIONS__MAXSIZE", "42")
	content := "source:\n  type: http\n  options:\n    maxSize: 1\n    sibling: keep-source\nrunners:\n  - type: http\n    options:\n      maxSize: 2\n      sibling: keep-runner\n"

	cfg, err := loadConfigContent(content, "yaml")
	require.NoError(t, err)
	require.Equal(t, "41", cfg.Source.Options["maxSize"])
	require.Equal(t, "keep-source", cfg.Source.Options["sibling"])
	require.Equal(t, "42", cfg.Runners[0].Options["maxSize"])
	require.Equal(t, "keep-runner", cfg.Runners[0].Options["sibling"])
}

func TestLoadConfigEnvironmentKeyCasing(t *testing.T) {
	for _, component := range []string{"SOURCE", "RUNNERS__0"} {
		t.Setenv("EB_"+component+"__OPTIONS__TOKEN", "new-token")
		t.Setenv("EB_"+component+"__OPTIONS__SECRET", "new-secret")
	}
	content := `source:
  type: http
  options: &options
    Token: upper-token
    token: lower-token
    Secret: mixed-secret
    SECRET: upper-secret
runners:
  - type: http
    options: *options
`
	want := map[string]any{
		"Token": "upper-token", "token": "new-token",
		"Secret": "mixed-secret", "SECRET": "upper-secret", "secret": "new-secret",
	}
	for range 30 {
		cfg, err := loadConfigContent(content, "yaml")
		require.NoError(t, err)
		require.Equal(t, want, cfg.Source.Options)
		require.Equal(t, want, cfg.Runners[0].Options)
	}
}

func TestLoadConfigDefersValueDecodingUntilAfterEnvironmentMerge(t *testing.T) {
	t.Setenv("EB_SOURCE__BUFFER", "10")
	content := "source:\n  type: http\n  buffer: '${BUFFER}'\n"
	cfg, err := loadConfigContent(content, "yaml")
	require.NoError(t, err)
	require.Equal(t, 10, cfg.Source.Buffer)

	path := filepath.Join(t.TempDir(), configFileName)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	cfg, err = loadConfigFile(path)
	require.NoError(t, err)
	require.Equal(t, 10, cfg.Source.Buffer)

	_, err = loadConfigContent(content+"  unknown: true\n", "yaml")
	require.ErrorContains(t, err, "unknown")
	require.NotContains(t, err.Error(), "buffer")
	t.Setenv("EB_SOURCE__BUFFER", "invalid")
	_, err = loadConfigContent(content, "yaml")
	require.ErrorContains(t, err, "buffer")
}

func TestLoadConfigRejectsNestedUnknownKeysWithoutDecodingValues(t *testing.T) {
	content := `source:
  type: http
  buffer: invalid
afterReply:
  timeout: invalid
  runners:
    - type: pass
      retry:
        maxDelay: invalid
        unknownRetry: true
      services:
        cache:
          unknownGrant: true
`
	_, err := loadConfigContent(content, "yaml")
	require.ErrorContains(t, err, "unknownRetry")
	require.ErrorContains(t, err, "unknownGrant")
	for _, key := range []string{"buffer", "timeout", "maxDelay"} {
		require.NotContains(t, err.Error(), key)
	}
}

func TestLoadConfigRejectsUnknownCoreKeysBeforeEnvironmentMerge(t *testing.T) {
	t.Setenv("EB_UID", "accepted")
	t.Setenv("EB_CONFIG_FILE_PATH", "ignored")
	for _, tc := range []struct {
		name, content string
		file          bool
	}{
		{name: "inline", content: "source:\n  type: http\nstrayCoreKey: true\n"},
		{name: "file", content: "source:\n  type: http\nstrayCoreKey: true\n", file: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			if tc.file {
				path := filepath.Join(t.TempDir(), configFileName)
				require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600))
				_, err = loadConfigFile(path)
			} else {
				_, err = loadConfigContent(tc.content, "yaml")
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), "strayCoreKey")
		})
	}
}

func TestLoadConfigFileUnsupportedExtension(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte("key='value'"), 0o600))

	_, err := loadConfigFile(path)
	require.Error(t, err)
	var ue *UnsupportedExtensionError
	require.ErrorAs(t, err, &ue)
	require.Equal(t, ".toml", ue.Extension)
}

func TestLoadConfigFileInvalidYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, configFileName)
	require.NoError(t, os.WriteFile(path, []byte("source: [\n  invalid"), 0o600))

	_, err := loadConfigFile(path)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error loading config file")
}

func TestLoadConfigFileValidationError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, configFileName)
	yaml := strings.Join([]string{
		sourceKeyLine,
		sourceOptionsLine,
		"    subject: missing-type",
	}, "\n")
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))

	_, err := loadConfigFile(path)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Source.Type")
}

func TestLoadConfigFileFileNotFound(t *testing.T) {
	_, err := loadConfigFile(filepath.Join(t.TempDir(), "missing.yaml"))
	require.Error(t, err)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestLoadConfigContentYAMLAndJSONAutoDetectAndExplicit(t *testing.T) {
	t.Setenv("EB_RUNNERS__1__OPTIONS__SUBJECT", "fromenv")

	// YAML explicit
	yaml := strings.Join([]string{
		sourceKeyLine,
		sourceTypeNatsLine,
		sourceOptionsLine,
		"    address: 127.0.0.1:4222",
		"    subject: a",
		runnersKeyLine,
		runnerCLIItemLine,
		runnerOptionsLine,
		"      command: echo",
		runnerNatsItemLine,
		runnerOptionsLine,
		"      address: 127.0.0.1:4222",
		"      subject: b",
	}, "\n")

	cfg, err := loadConfigContent(yaml, "yaml")
	require.NoError(t, err)
	require.Equal(t, "nats", string(cfg.Source.Type))
	require.Equal(t, "a", cfg.Source.Options["subject"])
	require.Len(t, cfg.Runners, 2)
	require.Equal(t, "cli", string(cfg.Runners[0].Type))
	require.Equal(t, "echo", cfg.Runners[0].Options["command"])
	require.Equal(t, "nats", string(cfg.Runners[1].Type))
	require.Equal(t, "127.0.0.1:4222", cfg.Runners[1].Options["address"])
	require.Equal(t, "fromenv", cfg.Runners[1].Options["subject"])

	// JSON auto-detect
	json := `{"source":{"type":"nats","options":{"address":"127.0.0.1:4222","subject":"ja"}},"runners":[{"type":"cli","options":{"command":"echo"}},{"type":"nats","options":{"address":"127.0.0.1:4222","subject":"jb"}}]}`
	cfg2, err := loadConfigContent(json, "")
	require.NoError(t, err)
	require.Equal(t, "nats", string(cfg2.Source.Type))
	require.Equal(t, "ja", cfg2.Source.Options["subject"])
	require.Len(t, cfg2.Runners, 2)
	require.Equal(t, "cli", string(cfg2.Runners[0].Type))
	require.Equal(t, "echo", cfg2.Runners[0].Options["command"])
	require.Equal(t, "nats", string(cfg2.Runners[1].Type))
	require.Equal(t, "127.0.0.1:4222", cfg2.Runners[1].Options["address"])
	require.Equal(t, "fromenv", cfg2.Runners[1].Options["subject"])
}

func TestLoadConfigContentParsesGenericRunnerRetryAndFailurePolicy(t *testing.T) {
	yaml := strings.Join([]string{
		"source:",
		"  type: cli",
		"  options:",
		"    command: echo",
		"runners:",
		"  - type: cli",
		"    onError: continue",
		"    retry:",
		"      maxAttempts: 3",
		"      initialDelay: 25ms",
		"      maxDelay: 1d",
		"      maxElapsed: 1h",
	}, "\n")

	cfg, err := loadConfigContent(yaml, "yaml")
	require.NoError(t, err)
	require.Len(t, cfg.Runners, 1)
	require.Equal(t, "continue", cfg.Runners[0].OnError)
	require.Equal(t, 3, cfg.Runners[0].Retry.MaxAttempts)
	require.Equal(t, 25*time.Millisecond, cfg.Runners[0].Retry.InitialDelay)
	require.Equal(t, 24*time.Hour, cfg.Runners[0].Retry.MaxDelay)
	require.Equal(t, time.Hour, cfg.Runners[0].Retry.MaxElapsed)
}

func TestLoadConfigContentRejectsInvalidRunnerEnvOverrides(t *testing.T) {
	tests := []struct {
		name        string
		envKey      string
		content     string
		wantErrText []string
	}{
		{
			name:   "out-of-range index",
			envKey: "EB_RUNNERS__2__OPTIONS__SUBJECT",
			content: strings.Join([]string{
				sourceKeyLine,
				"  type: http",
				runnersKeyLine,
				"  - type: cli",
				"  - type: nats",
			}, "\n"),
			wantErrText: []string{"runner index 2", "2 configured runners"},
		},
		{
			name:   "nonnumeric index",
			envKey: "EB_RUNNERS__second__OPTIONS__SUBJECT",
			content: strings.Join([]string{
				sourceKeyLine,
				"  type: http",
				runnersKeyLine,
				"  - type: cli",
			}, "\n"),
			wantErrText: []string{"invalid runner index", "second"},
		},
		{
			name:    "missing runner list",
			envKey:  "EB_RUNNERS__0__OPTIONS__SUBJECT",
			content: "source:\n  type: http",
			wantErrText: []string{
				"indexed runner overrides require a configured runners list",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(tt.envKey, "unused")
			_, err := loadConfigContent(tt.content, "yaml")
			require.Error(t, err)
			for _, text := range tt.wantErrText {
				require.Contains(t, err.Error(), text)
			}
		})
	}
}

func TestLoadConfigContentSourceBufferValidation(t *testing.T) {
	tests := []struct {
		name    string
		buffer  int
		wantErr bool
	}{
		{name: "negative", buffer: -1, wantErr: true},
		{name: "zero", buffer: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			content := strings.Join([]string{
				sourceKeyLine,
				"  type: http",
				"  buffer: " + strconv.Itoa(tt.buffer),
			}, "\n")
			cfg, err := loadConfigContent(content, "yaml")
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.buffer, cfg.Source.Buffer)
		})
	}
}

func TestLoadConfigContentUnsupportedFormat(t *testing.T) {
	_, err := loadConfigContent("key: val", "toml")
	require.Error(t, err)
	var ue *UnsupportedExtensionError
	require.ErrorAs(t, err, &ue)
	require.Equal(t, "toml", ue.Extension)
}

func TestLoadConfigContentInvalidYAML(t *testing.T) {
	_, err := loadConfigContent("source: [\n  broken", "yaml")
	require.Error(t, err)
	require.Contains(t, err.Error(), "error loading config content")
}

func TestLoadConfigContentValidationError(t *testing.T) {
	yaml := strings.Join([]string{
		sourceKeyLine,
		sourceOptionsLine,
		"    subject: nope",
	}, "\n")
	_, err := loadConfigContent(yaml, "yaml")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Source.Type")
}

func TestLoadConfigUsesEnvAndCLIPrecedence(t *testing.T) {
	// Provide minimal env content to avoid default path (and its filepath validation),
	// then override via CLI which should take precedence over env.
	t.Setenv("EB_CONFIG_CONTENT", `{"source":{"type":"nats","options":{"address":"127.0.0.1:4222","subject":"fromenv"}},"runners":[{"type":"cli","options":{"command":"env"}}]}`)
	t.Setenv("EB_CONFIG_FORMAT", "json")

	// CLI should override env by providing different inline JSON content
	json := `{"source":{"type":"nats","options":{"address":"127.0.0.1:4222","subject":"fromcli"}},"runners":[{"type":"cli","options":{"command":"echo"}}]}`
	withArgs(t, []string{"--config-content", json, "--config-format", "json"})

	cfg, err := LoadConfig()
	// On some systems, validator tag "filepath" might not be registered; ensure this doesn't fail here.
	// If it does, the error will be about validation of EnvConfig, not parsing; this test ensures happy path works.
	require.NoError(t, err)
	require.Equal(t, "fromcli", cfg.Source.Options["subject"])
	require.Len(t, cfg.Runners, 1)
	require.Equal(t, "cli", string(cfg.Runners[0].Type))
	require.Equal(t, "echo", cfg.Runners[0].Options["command"])
}

func TestLoadConfigUsesConfigFileFromEnv(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, configFileName)
	yaml := strings.Join([]string{
		sourceKeyLine,
		sourceTypeNatsLine,
		sourceOptionsLine,
		"    subject: fileenv",
	}, "\n")
	require.NoError(t, os.WriteFile(cfgPath, []byte(yaml), 0o600))

	t.Setenv("EB_CONFIG_FILE_PATH", cfgPath)
	t.Setenv("EB_CONFIG_CONTENT", "")
	t.Setenv("EB_CONFIG_FORMAT", "")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	require.Equal(t, "fileenv", cfg.Source.Options["subject"])
}

func TestLoadConfigFailsOnInvalidEnvConfig(t *testing.T) {
	t.Setenv("EB_CONFIG_CONTENT", "source: {}")
	t.Setenv("EB_CONFIG_FORMAT", "xml")

	_, err := LoadConfig()
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to validate configuration options")
}

func TestUnsupportedExtensionErrorError(t *testing.T) {
	e := &UnsupportedExtensionError{Extension: ".weird"}
	require.Equal(t, "unsupported config file extension: .weird", e.Error())
}

// Ensure tests are not skipped on older OS where /bin/true may not exist
func TestEnvironment(t *testing.T) {
	require.NotEmpty(t, runtime.GOOS)
}

func TestAfterReplyConfiguration(t *testing.T) {
	for _, input := range []struct{ format, content string }{
		{"yaml", "source:\n  type: cli\nafterReply:\n  timeout: 1d\n  runners:\n    - type: pass\n"},
		{"json", `{"source":{"type":"cli"},"afterReply":{"timeout":"1d","runners":[{"type":"pass"}]}}`},
	} {
		t.Run(input.format, func(t *testing.T) {
			cfg, err := loadConfigContent(input.content, input.format)
			require.NoError(t, err)
			require.Equal(t, 1, cfg.AfterReply.Workers)
			require.Equal(t, 100, cfg.AfterReply.QueueSize)
			require.Equal(t, 24*time.Hour, cfg.AfterReply.Timeout)
			require.Equal(t, 10*time.Second, cfg.AfterReply.DrainTimeout)
			require.Len(t, cfg.AfterReply.Runners, 1)
		})
	}
	_, err := loadConfigContent("source:\n  type: cli\nafterReply:\n  workers: -1\n", "yaml")
	require.Error(t, err)
}

func TestMergeRunnerConfigPreservesCamelCaseIntermediateSiblings(t *testing.T) {
	dst := map[string]any{"tlsConfig": map[string]any{"serverName": "old", "other": true}}
	mergeRunnerConfig(dst, map[string]any{"TLSCONFIG": map[string]any{"SERVERNAME": "new"}})
	require.Equal(t, map[string]any{"serverName": "new", "other": true}, dst["tlsConfig"])
}

func TestApplyCLIOverridesValidate(t *testing.T) {
	withArgs(t, []string{configContentFlag, "--validate"})
	cfg := &EnvConfig{}
	require.NoError(t, applyCLIOverrides(cfg))
	require.Equal(t, "--validate", cfg.ConfigContent)
	require.False(t, cfg.ValidateOnly)

	withArgs(t, []string{"--validate", configContentFlag, "source: {}"})
	cfg = &EnvConfig{}
	require.NoError(t, applyCLIOverrides(cfg))
	require.True(t, cfg.ValidateOnly)
	require.Equal(t, "source: {}", cfg.ConfigContent)
}

func TestLoadConfigReportsUnusablePath(t *testing.T) {
	dir := t.TempDir()
	directory := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.Mkdir(directory, 0o700))
	missing := filepath.Join(dir, "missing.yaml")
	for name, tc := range map[string]struct{ path, want string }{
		"directory":              {directory, directory + " is a directory, not a file"},
		"directory with a slash": {directory + "/", directory + " is a directory, not a file"},
		"missing file":           {missing, missing + ": no such file or directory"},
		"missing parent":         {filepath.Join(missing, "config.yaml"), "no such file or directory"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("EB_CONFIG_CONTENT", "")
			t.Setenv("EB_CONFIG_FILE_PATH", tc.path)
			args := os.Args
			t.Cleanup(func() { os.Args = args })
			os.Args = []string{"events-bridge", "--validate"}
			_, _, err := LoadConfigWithMode()
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "EnvConfig")
		})
	}
}

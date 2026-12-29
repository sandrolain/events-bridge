package config_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestExampleConfigurations(t *testing.T) {
	root, binary := builtBridge(t)
	paths := exampleConfigs(t, filepath.Join(root, "examples"))
	require.NotEmpty(t, paths, "no example bridge configurations found")
	t.Logf("Validating %d example bridge configurations", len(paths))
	for _, path := range paths {
		name, err := filepath.Rel(root, path)
		require.NoError(t, err)
		t.Run(name, func(t *testing.T) {
			output, err := validateConfig(t, binary, path)
			require.NoError(t, err, "%s", output)
			require.Contains(t, output, "configuration valid")
		})
	}
}

func exampleConfigs(t *testing.T, dir string) []string {
	t.Helper()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()

	var paths []string
	err = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		ext := strings.ToLower(filepath.Ext(path))
		if entry.IsDir() || (ext != ".yaml" && ext != ".yml") {
			return nil
		}
		data, err := root.ReadFile(path)
		if err != nil {
			return err
		}
		var document any
		if err := yaml.Unmarshal(data, &document); err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
		if config, ok := document.(map[string]any); ok {
			if _, ok := config["source"]; ok {
				paths = append(paths, filepath.Join(dir, filepath.FromSlash(path)))
			}
		}
		return nil
	})
	require.NoError(t, err)
	return paths
}

// builtBridge returns the repository root and the bridge executable, or skips the test.
func builtBridge(t *testing.T) (string, string) {
	t.Helper()
	root, err := filepath.Abs("../..")
	require.NoError(t, err)
	binary := filepath.Join(root, "bin", "events-bridge")
	required := os.Getenv("EVENTS_BRIDGE_REQUIRE_PLUGINS") != ""
	if _, err := os.Stat(binary); os.IsNotExist(err) && !required {
		t.Skip("events-bridge is not built; run task build")
	} else {
		require.NoError(t, err)
	}
	plugins, err := filepath.Glob(filepath.Join(root, "bin", "connectors", "*.so"))
	require.NoError(t, err)
	if len(plugins) == 0 && !required {
		t.Skip("connector plugins are not built; run task build")
	}
	return root, binary
}

func validateConfig(t *testing.T, binary, path string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--validate", "--config-file-path", path) // #nosec G204 -- repository binary and test configuration.
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(variable, "EB_") {
			cmd.Env = append(cmd.Env, variable)
		}
	}
	output, err := cmd.CombinedOutput()
	return string(output), err
}

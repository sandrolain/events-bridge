package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// EB_ variables override the configuration. EB_FUNCTION_MANAGER selects a role and must not.
func TestFunctionManagerVariableIsNotAnOverride(t *testing.T) {
	for name, content := range map[string]string{
		"single":    "source: {type: http}\nrunners: [{type: function, options: {name: a}}]\n",
		"pipelines": "pipelines:\n  - name: a\n    source: {type: http}\n    runners: [{type: function, options: {name: a}}]\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
			load := func() []*Config {
				fromFile, err := loadConfigFile(path)
				require.NoError(t, err)
				fromContent, err := loadConfigContent(content, "yaml")
				require.NoError(t, err)
				return []*Config{fromFile, fromContent}
			}
			without := load()
			t.Setenv("EB_FUNCTION_MANAGER", "external")
			require.Equal(t, without, load())
		})
	}
}

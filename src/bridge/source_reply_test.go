package bridge

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/stretchr/testify/require"
)

// buildSourcePlugin returns the built connector plugin, or compiles it with the same instrumentation
// as the test binary. A process cannot load two copies of a plugin, and other tests load the built one.
func buildSourcePlugin(t *testing.T, name string) string {
	t.Helper()
	if built := connectorPlugin(t, name); !raceEnabled {
		if _, err := os.Stat(built); err == nil {
			return built
		}
	}
	path := filepath.Join(t.TempDir(), name+".so")
	args := []string{"build", "-buildmode=plugin"}
	if raceEnabled {
		args = append(args, "-race")
	}
	if mode := testing.CoverMode(); mode != "" {
		args = append(args, "-cover", "-covermode="+mode, "-coverpkg=github.com/sandrolain/events-bridge/src/...")
	}
	args = append(args, "-o", path, "../connectors/"+name)
	cmd := exec.Command("go", args...) // #nosec G204 -- connector package chosen by the test.
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("%s plugin unavailable: build failed: %v: %s", name, err, out)
	}
	return path
}

func TestCheckSourceReply(t *testing.T) {
	mcpPlugin := buildSourcePlugin(t, "mcp")
	cfg := connectors.SourceConfig{Type: "mcp"}

	require.ErrorContains(t, checkSourceReplyAt(mcpPlugin, cfg), "requires source.reply: true")
	cfg.Reply = true
	require.NoError(t, checkSourceReplyAt(mcpPlugin, cfg))

	other := connectors.SourceConfig{Type: "scheduler"}
	require.NoError(t, checkSourceReplyAt(buildSourcePlugin(t, "scheduler"), other), "other sources are unaffected")
}

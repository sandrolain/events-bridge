package bridge

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

// buildPermanentPlugin compiles testdata/permanentplugin as a Go plugin in a temporary directory.
// plugin.Open refuses a plugin built with different instrumentation from the test binary, so the
// plugin gets the same -race and coverage settings.
func buildPermanentPlugin(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "permanentplugin.so")
	args := []string{"build", "-buildmode=plugin"}
	if raceEnabled {
		args = append(args, "-race")
	}
	if mode := testing.CoverMode(); mode != "" {
		args = append(args, "-cover", "-covermode="+mode, "-coverpkg=github.com/sandrolain/events-bridge/src/...")
	}
	args = append(args, "-o", path, "./testdata/permanentplugin")
	cmd := exec.Command("go", args...) // #nosec G204 -- fixed test package.
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("permanent test plugin unavailable: build failed: %v: %s", err, out)
	}
	return path
}

// TestPermanentMarkerCrossesPluginBoundary loads a really built plugin, runs it through the bridge
// and checks that the host sees the permanent marker: no retry, and a permanent eb.error.class.
func TestPermanentMarkerCrossesPluginBoundary(t *testing.T) {
	path := buildPermanentPlugin(t)
	runner, err := utils.LoadPluginAndConfig[connectors.Runner](path, connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runner.Close()) })

	// Direct call through the retry loop: the marker must stop it after one attempt.
	b := &EventsBridge{logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))
	err = b.callRunnerWithRetry(context.Background(), msg, 0, "permanent", runner, fastRetry)
	require.Error(t, err)
	require.True(t, message.IsPermanent(err), "host must recognise the plugin's permanent marker")
	counter, ok := runner.(interface{ Calls() int })
	require.True(t, ok, "plugin runner must expose Calls")
	require.Equal(t, 1, counter.Calls(), "permanent plugin error must not be retried")

	// Full path: the failure record reports the class from the marker.
	callsBefore := counter.Calls()
	dest := &deliveryRunner{}
	mainRunner := &deliveryRunner{}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.runners[0].Runner = runner
	_, keep, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, runner,
		connectors.RunnerConfig{Type: "permanent", Retry: fastRetry}, nil, nil)
	require.NoError(t, err)
	require.False(t, keep)
	require.Equal(t, "permanent", dest.lastInput(t).metadata["eb.error.class"])
	require.Equal(t, int32(1), dest.calls.Load())
	require.Equal(t, callsBefore+1, counter.Calls(), "pipeline run must call the plugin once")
}

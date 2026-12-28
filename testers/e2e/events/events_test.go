//go:build e2e

package eventse2e

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/testers/e2e/internal/bridgefixture"
	"github.com/stretchr/testify/require"
)

const eventTimeout = 8 * time.Second
const bridgeShutdownTimeout = 30 * time.Second

func TestEventPipelines(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_EVENTS_E2E") != "1" {
		t.Skip("run through task test-e2e-events")
	}
	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	runDir := t.TempDir()
	binDir := filepath.Join(runDir, "bin")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	require.NoError(t, bridgefixture.Build(ctx, root, binDir, filepath.Join(runDir, "tmp"), "http", "jsonata", "nats"))
	binary := filepath.Join(binDir, "events-bridge")

	t.Run("Version", func(t *testing.T) {
		// #nosec G204 -- The binary is compiled from this checkout by bridgefixture.Build.
		cmd := exec.Command(binary, "--version")
		cmd.Dir = filepath.Dir(binary)
		cmd.Env = append(os.Environ(), "EB_CONFIG_FILE_PATH="+filepath.Join(runDir, "missing-config.yaml"), "LOG_LEVEL=invalid")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		require.Contains(t, string(output), bridgefixture.Version)
		require.Contains(t, string(output), runtime.Version())

		address := httpAddress(t)
		process := startBridgeProcess(t, binary, config.Config{
			Source: connectors.SourceConfig{Type: "http", Options: map[string]any{"address": address, "method": "POST", "path": "/events"}},
		})
		waitHTTPSource(t, address)
		log, err := os.ReadFile(process.logPath)
		require.NoError(t, err)
		require.Contains(t, string(log), "starting events bridge")
		require.Contains(t, string(log), bridgefixture.Version)
	})

	t.Run("HTTP", func(t *testing.T) { testHTTPPipeline(t, binary) })
	t.Run("OTLP metrics", func(t *testing.T) { testOTLPMetricsPipeline(t, binary) })
	t.Run("NATS Core", func(t *testing.T) { testNATSCorePipeline(t, binary) })
	t.Run("JetStream", func(t *testing.T) { testJetStreamPipeline(t, binary) })
}

func startBridge(t *testing.T, binary string, cfg config.Config) string {
	return startBridgeProcess(t, binary, cfg).logPath
}

type bridgeProcess struct {
	cmd     *exec.Cmd
	logPath string
	exited  chan struct{}
	waitErr error
}

func startBridgeProcess(t *testing.T, binary string, cfg config.Config) *bridgeProcess {
	t.Helper()
	data := configJSON(t, cfg)
	log, err := os.CreateTemp(t.TempDir(), "bridge-*.log")
	require.NoError(t, err)
	t.Cleanup(func() {
		if t.Failed() {
			// #nosec G304 -- The log is created in this test's temporary directory.
			output, err := os.ReadFile(log.Name())
			require.NoError(t, err)
			t.Logf("Events Bridge log:\n%s", output)
		}
		require.NoError(t, log.Close())
	})

	// #nosec G204 -- The binary is compiled from this checkout by bridgefixture.Build.
	cmd := exec.Command(binary)
	cmd.Dir = filepath.Dir(binary)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "EB_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "EB_CONFIG_CONTENT="+string(data), "EB_CONFIG_FORMAT=json")
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	process := &bridgeProcess{cmd: cmd, logPath: log.Name(), exited: make(chan struct{})}
	go func() {
		process.waitErr = cmd.Wait()
		close(process.exited)
	}()
	t.Cleanup(func() {
		select {
		case <-process.exited:
			require.NoError(t, process.waitErr)
			return
		default:
		}
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-process.exited:
			require.NoError(t, process.waitErr)
		case <-time.After(bridgeShutdownTimeout):
			_ = cmd.Process.Kill()
			<-process.exited
			t.Error("Events Bridge did not shut down after interrupt")
		}
	})
	return process
}

// configJSON omits unset sections: the bridge rejects an explicit null for some of them.
func configJSON(t *testing.T, cfg config.Config) []byte {
	t.Helper()
	data, err := json.Marshal(cfg)
	require.NoError(t, err)
	sections := map[string]json.RawMessage{}
	require.NoError(t, json.Unmarshal(data, &sections))
	for name, value := range sections {
		if string(value) == "null" {
			delete(sections, name)
		}
	}
	data, err = json.Marshal(sections)
	require.NoError(t, err)
	return data
}

func (p *bridgeProcess) stop(t *testing.T, signal os.Signal) {
	t.Helper()
	require.NoError(t, p.cmd.Process.Signal(signal))
	select {
	case <-p.exited:
		require.NoError(t, p.waitErr)
	case <-time.After(bridgeShutdownTimeout):
		_ = p.cmd.Process.Kill()
		<-p.exited
		t.Fatal("Events Bridge did not shut down after signal")
	}
}

func httpAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

func waitHTTPSource(t *testing.T, address string) {
	t.Helper()
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", address, 150*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, eventTimeout, 30*time.Millisecond, "HTTP source did not open its listener")
}

func transform(expression string) connectors.RunnerConfig {
	return connectors.RunnerConfig{
		Type: "jsonata",
		Options: map[string]any{
			"expression":     expression,
			"exposeMetadata": true,
		},
	}
}

func publishHTTP(destination string) connectors.RunnerConfig {
	return connectors.RunnerConfig{
		Type:    "http",
		Options: map[string]any{"method": "POST", "url": destination, "timeout": "10s"},
	}
}

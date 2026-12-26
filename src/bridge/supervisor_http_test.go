package bridge

import (
	"context"
	"io"
	"os/exec"

	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

func postStatus(address string) int {
	client := &http.Client{Timeout: time.Second}
	response, err := client.Post("http://"+address+"/in", "application/json", strings.NewReader("{}"))
	if err != nil {
		return 0
	}
	defer func() { _ = response.Body.Close() }()
	return response.StatusCode
}

// runInChildProcess reruns the calling test alone: plugin.Open refuses to load a package twice, and
// other tests of this binary may already have loaded the connector.
func runInChildProcess(t *testing.T) bool {
	t.Helper()
	const marker = "EB_TEST_CHILD_PROCESS"
	if os.Getenv(marker) == "1" {
		return false
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v") // #nosec G204 G702 -- reruns this test binary.
	cmd.Env = append(os.Environ(), marker+"=1")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.Contains(t, string(out), "--- PASS: "+t.Name(), "%s", out)
	return true
}

func TestPanicRecoveryRebuildsOneHTTPPipeline(t *testing.T) {
	if runInChildProcess(t) {
		return
	}
	plugin := buildSourcePlugin(t, "http")
	addresses := map[string]string{"orders": freeAddress(t), "invoices": freeAddress(t)}
	cfg := testSupervisorConfig("orders", "invoices")
	cfg.Restart = panicRestartConfig(1)
	for i := range cfg.Pipelines {
		cfg.Pipelines[i].Source.Type = cfg.Pipelines[i].Name
	}

	var ordersBuilds, invoicesBuilds atomic.Int32
	s, err := newSupervisor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(cfg *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		name := cfg.Source.Type
		source, err := utils.LoadPluginAndConfig[connectors.Source](plugin, connectors.NewSourceMethodName, connectors.NewSourceConfigName, map[string]any{
			"address": addresses[name], "method": "POST", "path": "/in",
		})
		if err != nil {
			return nil, err
		}
		b := testSupervisorBridge(source)
		if name != "orders" {
			invoicesBuilds.Add(1)
		} else if ordersBuilds.Add(1) == 1 {
			b.runners = []RunnerItem{panicRunnerItem(&closeCountingRunner{process: panickingRunner})}
		}
		return b, nil
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := make(chan error, 1)
	go func() { run <- s.Run(ctx) }()

	accepted := func(name string) func() bool {
		return func() bool { return postStatus(addresses[name]) == http.StatusAccepted }
	}
	require.Eventually(t, accepted("invoices"), 5*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return postStatus(addresses["orders"]) != 0 }, 5*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return ordersBuilds.Load() == 2 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, http.StatusAccepted, postStatus(addresses["invoices"]), "the other pipeline keeps answering")
	require.Eventually(t, accepted("orders"), 5*time.Second, 20*time.Millisecond, "a kept-alive client reaches the rebuilt source")
	require.EqualValues(t, 1, invoicesBuilds.Load())

	cancel()
	require.ErrorIs(t, receivePanicTest(t, run), context.Canceled)
	require.NoError(t, s.Close())
}

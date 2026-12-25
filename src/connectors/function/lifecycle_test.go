package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/sdk/evbf"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/function/internal/release"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

type lifecycleBuildSource struct{}

func (lifecycleBuildSource) Snapshot(context.Context, string) (connectors.BuildSnapshot, error) {
	return connectors.BuildSnapshot{}, nil
}
func (lifecycleBuildSource) Close() error { return nil }

func TestRunnerCanRebuildAfterClose(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := release.OpenStore(root)
	require.NoError(t, err)
	allowReleaseCleanup(t, root)
	stage, err := store.Stage()
	require.NoError(t, err)
	var response bytes.Buffer
	require.NoError(t, evbf.WriteFrame(&response, evbf.Frame{Envelope: evbf.Envelope{Type: "response", Metadata: map[string]string{"handled": "yes"}}, Body: []byte("function output")}, evbf.Limits{}))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "index.js"), response.Bytes(), 0o600))
	rel, err := store.Publish(stage, "lifecycle-release", "typescript", "node", "index.js", "rev", "fingerprint")
	require.NoError(t, err)
	require.NoError(t, store.Activate(rel.ID))
	tools := filepath.Join(t.TempDir(), "tools")
	require.NoError(t, os.Mkdir(tools, 0o700))
	nodePath := filepath.Join(tools, "node")
	require.NoError(t, os.WriteFile(nodePath, []byte("#!/bin/sh\ncat \"$1\" >&3\n"), 0o600))
	require.NoError(t, os.Chmod(nodePath, 0o700)) // #nosec G302 -- the fake Node runtime must be executable in the isolated test directory.
	t.Setenv("PATH", tools+string(os.PathListSeparator)+os.Getenv("PATH"))
	cfg := &RunnerConfig{Source: connectors.BuildSourceConfig{Type: "filesystem"}, Runtime: "typescript", ReleasePath: root, TypeScriptEntryPoint: "index.js", InvokeTimeout: time.Second}
	baseline := runtime.NumGoroutine()
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		runner := &FunctionRunner{cfg: cfg, provider: lifecycleBuildSource{}, store: store, logger: slog.Default(), ctx: ctx, cancel: cancel, pollDone: make(chan struct{})}
		close(runner.pollDone)
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("input"), map[string]string{"event.type": "test"}))
		require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
		data, err := msg.GetData()
		require.NoError(t, err)
		require.Equal(t, []byte("function output"), data)
		require.NoError(t, runner.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

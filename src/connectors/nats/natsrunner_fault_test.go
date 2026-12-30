package main

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

// A connection that closes after its last reconnect attempt must be reported, so the supervisor restarts the pipeline.
func TestNATSRunnerReportsFaultWhenConnectionCloses(t *testing.T) {
	addr, stopServer := startNATSServer(t)
	runner, err := NewRunner(&RunnerConfig{
		Address: addr, Subject: "out", Mode: modePublish, Timeout: time.Second,
		MaxReconnects: 2, ReconnectWait: 20 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()

	faults := make(chan error, 1)
	setFaultChannel(t, runner, faults)

	stopServer()
	select {
	case <-faults:
	case <-time.After(15 * time.Second):
		t.Fatal("no fault was reported after the connection closed for good")
	}
}

func TestNATSRunnerCloseDoesNotReportFault(t *testing.T) {
	addr, stopServer := startNATSServer(t)
	defer stopServer()
	runner, err := NewRunner(&RunnerConfig{Address: addr, Subject: "out", Mode: modePublish, Timeout: time.Second})
	require.NoError(t, err)

	faults := make(chan error, 1)
	setFaultChannel(t, runner, faults)
	require.NoError(t, runner.Close())
	select {
	case err := <-faults:
		t.Fatalf("a normal Close reported a fault: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
}

// Event metadata can hold secrets, so the debug log names the subject and size but no metadata values.
func TestNATSRunnerPublishDoesNotLogMetadataValues(t *testing.T) {
	addr, stopServer := startNATSServer(t)
	defer stopServer()
	runner, err := NewRunner(&RunnerConfig{Address: addr, Subject: "out", Mode: modePublish, Timeout: time.Second})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx := connectors.WithLogger(context.Background(), logger)
	input := message.NewRunnerMessage(&testSrcMsg{data: []byte("body"), meta: map[string]string{"token": "super-secret-value"}})
	require.NoError(t, runner.Process(ctx, message.NewRunnerInput(input)))

	require.Contains(t, logs.String(), "NATS message published")
	require.False(t, strings.Contains(logs.String(), "super-secret-value"), "debug log contains a metadata value: %s", logs.String())
}

// setFaultChannel routes the runner faults to a channel that keeps the first fault.
func setFaultChannel(t *testing.T, runner connectors.Runner, faults chan<- error) {
	t.Helper()
	aware, ok := runner.(connectors.FaultAware)
	require.True(t, ok, "NATS runner does not report faults")
	aware.SetFaultHandler(func(err error) {
		select {
		case faults <- err:
		default:
		}
	})
}

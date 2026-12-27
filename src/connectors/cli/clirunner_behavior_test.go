package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/subprocess"
)

func TestCLIRunnerConstructorValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  any
		want string
	}{
		{name: "wrong type", cfg: struct{}{}, want: "invalid config type"},
		{name: "missing command", cfg: &RunnerConfig{}, want: "command"},
		{name: "command not allowlisted", cfg: &RunnerConfig{Command: "echo", AllowedCommands: []string{"cat"}}, want: "not in allowlist"},
		{name: "bad format", cfg: &RunnerConfig{Command: "echo", Format: "xml"}, want: "invalid format"},
		{name: "shell disabled", cfg: &RunnerConfig{Command: "sh"}, want: "shell commands are disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewRunner(tc.cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewRunner error = %v; want containing %q", err, tc.want)
			}
		})
	}
}

func TestCLIRunnerCloseWithoutExecutorIsSafe(t *testing.T) {
	for _, runner := range []*CLIRunner{{cfg: &RunnerConfig{}}, {cfg: &RunnerConfig{LongRunning: true}}} {
		if err := runner.Close(); err != nil {
			t.Fatalf("Close on unstarted runner = %v", err)
		}
	}
}

func TestCLIRunnerProcessRejectsCancelledParentBeforeEncoding(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	runner := &CLIRunner{cfg: &RunnerConfig{}}
	if err := runner.Process(ctx, nil); err != context.Canceled {
		t.Fatalf("Process error = %v; want context.Canceled", err)
	}
}

func TestCLIRunnerRunOnceReportsCommandFailureAndTimeout(t *testing.T) {
	if !subprocess.ResponseFDSupported() {
		t.Skip("file descriptor 3 is unsupported on this platform")
	}
	cfg := &BaseConfig{Command: "/bin/sh", Args: []string{"-c", "exit 7"}, UseShell: true, Timeout: time.Second}
	executor, err := NewCommandExecutor(cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	runner := &CLIRunner{cfg: &RunnerConfig{Timeout: time.Second}, executor: executor, slog: executor.slog}
	if _, err := runner.runOnce(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "exit status 7") {
		t.Fatalf("runOnce command error = %v; want exit status", err)
	}

	cfg.Args = []string{"-c", "sleep 2"}
	executor, err = NewCommandExecutor(cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	runner.executor = executor
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := runner.runOnce(ctx, nil); err == nil || !strings.Contains(err.Error(), "exceeded its timeout") {
		t.Fatalf("runOnce timeout error = %v; want timeout", err)
	}
}

func TestCLILongRunningRunnerProcessesAndClosesInput(t *testing.T) {
	runner, err := NewRunner(&RunnerConfig{
		Command: "/bin/sh", Args: []string{"-c", "cat >/dev/null"}, UseShell: true,
		Format: "evbf", LongRunning: true, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(&mockSourceMessage{id: []byte("event-1"), metadata: map[string]string{"kind": "test"}, data: []byte("body")})
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatalf("long-running Process: %v", err)
	}
	if err := runner.Close(); err != nil {
		t.Fatalf("Close after stdin EOF: %v", err)
	}
	if err := runner.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

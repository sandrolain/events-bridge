package main

import (
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/utils"
)

func TestRunnerConfig(t *testing.T) {
	cases := []struct {
		name    string
		options map[string]any
		problem string
	}{
		{"name missing", map[string]any{"source": map[string]any{"type": "git"}}, "name"},
		{"invalid name", map[string]any{"name": "bad/name", "source": map[string]any{"type": "git"}}, "name"},
		{"source missing", map[string]any{"name": "test"}, "source"},
		{"poll interval zero", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "pollInterval": "0s"}, "pollInterval"},
		{"build timeout zero", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "buildTimeout": "0s"}, "buildTimeout"},
		{"ready timeout zero", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "readyTimeout": "0s"}, "readyTimeout"},
		{"timeout zero", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "timeout": "0s"}, "timeout"},
		{"response limit zero", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "maxResponseBytes": 0}, "maxResponseBytes"},
		{"pids zero", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "pidsLimit": 0}, "pidsLimit"},
		{"host network", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "network": "host"}, "network"},
		{"reserved socket env", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "env": map[string]any{"SOCKET": "/tmp/x"}}, "SOCKET"},
		{"reserved docker env", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "env": map[string]any{"DOCKER_HOST": "tcp://x"}}, "DOCKER_HOST"},
		{"relative socket dir", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "socketDir": "relative"}, "socket"},
		{"long socket path", map[string]any{"name": "test", "source": map[string]any{"type": "git"}, "socketDir": "/" + strings.Repeat("x", 100)}, "socket"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := utils.ParseConfig(tc.options, new(RunnerConfig))
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.problem)) {
				t.Fatalf("ParseConfig error = %v, want mention %q", err, tc.problem)
			}
		})
	}
	for _, key := range []string{
		"runtime", "releasePath", "typescriptEntryPoint", "invokeTimeout", "buildSandbox", "memoryLimit", "cpuTime",
		"maxBuildOutputBytes", "maxSourceFiles", "maxSourceBytes", "maxEnvelopeBytes", "maxBodyBytes", "maxFrameBytes",
		"captureOutput", "buildEnvironment",
	} {
		t.Run("legacy "+key, func(t *testing.T) {
			err := utils.ParseConfig(map[string]any{"name": "test", "source": map[string]any{"type": "git"}, key: "old"}, new(RunnerConfig))
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("ParseConfig error = %v, want mention %q", err, key)
			}
		})
	}
	cfg := new(RunnerConfig)
	if err := utils.ParseConfig(map[string]any{"name": "test", "source": map[string]any{"type": "git"}}, cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Dockerfile != "Dockerfile" || cfg.PollInterval != time.Minute || cfg.BuildTimeout != 10*time.Minute || cfg.ReadyTimeout != 30*time.Second || cfg.Timeout != 30*time.Second || cfg.MaxResponseBytes != 10485760 || cfg.Memory != "256m" || cfg.CPUs != "1" || cfg.PidsLimit != 128 || cfg.Owner != "events-bridge" || cfg.SocketVolume != "events-bridge-functions" || cfg.SocketDir != "/run/events-bridge/functions" {
		t.Fatalf("defaults = %#v", cfg)
	}
}

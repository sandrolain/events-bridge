package main

import (
	"context"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/sandrolain/events-bridge/src/workspace"
	"github.com/stretchr/testify/require"
)

func TestNewRunnerValidatesVolumes(t *testing.T) {
	const cache = "hugo-cache"
	tests := []struct {
		name    string
		volumes []VolumeConfig
		valid   bool
	}{
		{"cache", []VolumeConfig{{cache, "/cache"}}, true},
		{"shortest name", []VolumeConfig{{"a1", "/cache"}}, true},
		{"all name characters", []VolumeConfig{{"A_b.c-1", "/cache"}}, true},
		{"similar to the workspace", []VolumeConfig{{cache, "/workspace-cache"}}, true},
		{"beside the socket", []VolumeConfig{{cache, "/var/cache"}}, true},
		{"one volume at two targets", []VolumeConfig{{cache, "/a"}, {cache, "/b"}}, true},
		{"empty name", []VolumeConfig{{"", "/cache"}}, false},
		{"one character", []VolumeConfig{{"a", "/cache"}}, false},
		{"host path", []VolumeConfig{{"/srv/data", "/cache"}}, false},
		{"relative path", []VolumeConfig{{"../x", "/cache"}}, false},
		{"added option", []VolumeConfig{{"x,readonly", "/cache"}}, false},
		{"space", []VolumeConfig{{"x y", "/cache"}}, false},
		{"trailing newline", []VolumeConfig{{"cache\n", "/cache"}}, false},
		{"leading dash", []VolumeConfig{{"-cache", "/cache"}}, false},
		{"empty target", []VolumeConfig{{cache, ""}}, false},
		{"relative target", []VolumeConfig{{cache, "cache"}}, false},
		{"root", []VolumeConfig{{cache, "/"}}, false},
		{"trailing slash", []VolumeConfig{{cache, "/cache/"}}, false},
		{"parent in target", []VolumeConfig{{cache, "/a/../b"}}, false},
		{"option in target", []VolumeConfig{{cache, "/a,readonly"}}, false},
		{"workspace", []VolumeConfig{{cache, "/workspace"}}, false},
		{"inside the workspace", []VolumeConfig{{cache, "/workspace/cache"}}, false},
		{"socket", []VolumeConfig{{cache, "/var/run/docker.sock"}}, false},
		{"socket directory", []VolumeConfig{{cache, "/var/run"}}, false},
		{"above the socket", []VolumeConfig{{cache, "/var"}}, false},
		{"same target twice", []VolumeConfig{{cache, "/cache"}, {"other", "/cache"}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binary := fakeDocker(t, "#!/bin/sh\nexit 0\n")
			_, err := NewRunner(&RunnerConfig{Image: "busybox", Command: []string{"true"}, DockerBinary: binary, Volumes: tt.volumes})
			if tt.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "volumes[")
			}
		})
	}
}

func TestVolumesOptionParsing(t *testing.T) {
	parse := func(entry map[string]any) (*RunnerConfig, error) {
		cfg := new(RunnerConfig)
		return cfg, utils.ParseConfig(map[string]any{"image": "busybox", "command": []any{"true"}, "volumes": []any{entry}}, cfg)
	}
	cfg, err := parse(map[string]any{"name": "hugo-cache", "target": "/cache"})
	require.NoError(t, err)
	require.Equal(t, []VolumeConfig{{Name: "hugo-cache", Target: "/cache"}}, cfg.Volumes)
	for name, entry := range map[string]map[string]any{
		"missing name":   {"target": "/cache"},
		"missing target": {"name": "hugo-cache"},
		"unknown key":    {"name": "hugo-cache", "target": "/cache", "source": "/srv/data"},
	} {
		_, err := parse(entry)
		require.Error(t, err, name)
	}
}

func dockerCalls(t *testing.T, cfg RunnerConfig) (calls []string, workspaceDir string) {
	t.Helper()
	argsLog := filepath.Join(t.TempDir(), "args.log")
	t.Setenv("DOCKER_ARGS_LOG", argsLog)
	cfg.Image, cfg.Command = "busybox", []string{"true"}
	cfg.DockerBinary, cfg.Timeout = fakeDocker(t, "#!/bin/sh\nexit 0\n"), 30*time.Second
	runner, err := NewRunner(&cfg)
	require.NoError(t, err)
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(w)
	require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(msg)))
	log := regexp.MustCompile(`events-bridge-[0-9a-f]{24}`).ReplaceAllString(readArgsLog(t, argsLog), "JOB")
	return strings.Split(strings.TrimSpace(log), "\n"), w.Dir()
}

func TestDockerRunnerCommandLineWithAndWithoutVolumes(t *testing.T) {
	calls, dir := dockerCalls(t, RunnerConfig{})
	require.Contains(t, calls, "run --name JOB --label events-bridge.owner=events-bridge --label events-bridge.run=JOB"+
		" --mount type=bind,source="+dir+",target=/workspace --workdir /workspace busybox true")
	require.Contains(t, calls, "rm -f -v JOB")

	calls, dir = dockerCalls(t, RunnerConfig{MountDockerSocket: true, Volumes: []VolumeConfig{{"hugo-cache", "/cache"}, {"npm-cache", "/npm"}}})
	require.Contains(t, calls, "run --name JOB --label events-bridge.owner=events-bridge --label events-bridge.run=JOB"+
		" --mount type=bind,source="+dir+",target=/workspace"+
		" --mount type=bind,source=/var/run/docker.sock,target=/var/run/docker.sock"+
		" --mount type=volume,source=hugo-cache,target=/cache"+
		" --mount type=volume,source=npm-cache,target=/npm --workdir /workspace busybox true")
}

package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMountWriteAccess(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		readOnly   bool
		allowed    []string
		file       string
		wantResult string
		wantOnHost bool
	}{
		{name: "read-only mount denies writes", readOnly: true, file: "out.txt", wantResult: "denied"},
		{name: "writable mount allows writes", readOnly: false, file: "out.txt", wantResult: "ok", wantOnHost: true},
		{name: "writable mount allows an allowed path", readOnly: false, allowed: []string{"data"}, file: "data/out.txt", wantResult: "ok", wantOnHost: true},
		{name: "writable mount denies a path outside allowedPaths", readOnly: false, allowed: []string{"data"}, file: "out.txt", wantResult: "denied"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(root, "data"), 0o700))
			runner, err := NewRunner(&RunnerConfig{
				Path:          getTestAssetPath("writerunner.wasm"),
				Timeout:       10 * time.Second,
				Format:        "evbf",
				MountPath:     root,
				ReadOnlyMount: tc.readOnly,
				AllowedPaths:  tc.allowed,
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, runner.Close()) }()

			msg := createDataMessage(tc.file)
			require.NoError(t, processBounded(t, runner, msg, 10*time.Second))
			meta, err := msg.GetMetadata()
			require.NoError(t, err)
			require.Equal(t, tc.wantResult, meta["write"])
			_, statErr := os.Stat(filepath.Join(root, tc.file))
			require.Equal(t, tc.wantOnHost, statErr == nil)
		})
	}
}

func TestNewRunnerRejectsAllowedPathOutsideMountWhenWritable(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "file.txt"), nil, 0o600))
	for _, allowed := range []string{"../outside", "/etc", ".", "missing", "file.txt"} {
		_, err := NewRunner(&RunnerConfig{
			Path: getTestAssetPath(testWasmFile), Timeout: time.Second, Format: "evbf",
			MountPath: root, ReadOnlyMount: false, AllowedPaths: []string{allowed},
		})
		require.Error(t, err, "allowedPaths entry %q was accepted", allowed)
	}
}

// A writable mount is the directory itself: a relative path that climbs above it must not reach the host parent.
func TestWritableMountCannotWriteAboveTheMount(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	root := filepath.Join(base, "mount")
	require.NoError(t, os.Mkdir(root, 0o700))
	runner, err := NewRunner(&RunnerConfig{
		Path: getTestAssetPath("writerunner.wasm"), Timeout: 10 * time.Second, Format: "evbf",
		MountPath: root, ReadOnlyMount: false,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, runner.Close()) }()

	require.NoError(t, processBounded(t, runner, createDataMessage("../escaped.txt"), 10*time.Second))
	_, err = os.Stat(filepath.Join(base, "escaped.txt"))
	require.True(t, os.IsNotExist(err), "the module wrote above the mount: %v", err)
}

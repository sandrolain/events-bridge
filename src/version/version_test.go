package version

import (
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCommitFromBuildSettings(t *testing.T) {
	tests := []struct {
		name     string
		settings []debug.BuildSetting
		want     string
	}{
		{name: "revision", settings: []debug.BuildSetting{{Key: "vcs.revision", Value: "abc123"}}, want: "abc123"},
		{name: "modified revision", settings: []debug.BuildSetting{{Key: "vcs.revision", Value: "abc123"}, {Key: "vcs.modified", Value: "true"}}, want: "abc123-dirty"},
		{name: "missing revision", settings: []debug.BuildSetting{{Key: "vcs.modified", Value: "true"}}, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, commitFromBuildSettings(tt.settings))
		})
	}
}

func TestInfoString(t *testing.T) {
	info := Info{Version: "v1.2.3", Commit: "abc123", GoVersion: runtime.Version()}
	require.Equal(t, "events-bridge v1.2.3 (commit abc123, "+runtime.Version()+")", info.String())
}

func TestGetDefaults(t *testing.T) {
	info := Get()
	require.Equal(t, "dev", info.Version)
	require.NotEmpty(t, info.Commit)
	require.Equal(t, runtime.Version(), info.GoVersion)
}

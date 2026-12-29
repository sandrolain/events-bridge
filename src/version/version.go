// Package version reports build information for the Events Bridge executable.
// Connectors must not import this package: they are Go plugins, and linker flags
// apply only to the executable.
package version

import (
	"runtime"
	"runtime/debug"
)

// Set with -ldflags "-X <package>.version=... -X <package>.commit=...".
var version, commit string

// Info contains the version and toolchain details for a build.
type Info struct {
	Version   string
	Commit    string
	GoVersion string
}

// Get returns the version details for the running executable.
func Get() Info {
	resolvedVersion := version
	if resolvedVersion == "" {
		resolvedVersion = "dev"
	}

	resolvedCommit := commit
	if resolvedCommit == "" {
		if buildInfo, ok := debug.ReadBuildInfo(); ok {
			resolvedCommit = commitFromBuildSettings(buildInfo.Settings)
		}
	}
	if resolvedCommit == "" {
		resolvedCommit = "unknown"
	}

	return Info{
		Version:   resolvedVersion,
		Commit:    resolvedCommit,
		GoVersion: runtime.Version(),
	}
}

// String formats the build details on one line.
func (i Info) String() string {
	return "events-bridge " + i.Version + " (commit " + i.Commit + ", " + i.GoVersion + ")"
}

func commitFromBuildSettings(settings []debug.BuildSetting) string {
	revision := ""
	modified := false
	for _, setting := range settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.modified":
			modified = setting.Value == "true"
		}
	}
	if revision == "" {
		return ""
	}
	if modified {
		revision += "-dirty"
	}
	return revision
}

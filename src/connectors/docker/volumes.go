package main

import (
	"fmt"
	"regexp"
	"strings"
)

// volumeNamePattern is Docker's rule for local volume names. It excludes host paths and
// the commas that would add mount options.
var volumeNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]+$`)

func validateVolumes(volumes []VolumeConfig) error {
	targets := make(map[string]struct{}, len(volumes))
	for i, volume := range volumes {
		if !volumeNamePattern.MatchString(volume.Name) {
			return fmt.Errorf("volumes[%d].name %q must be a volume name, not a path: at least two letters, digits, '_', '.' or '-', starting with a letter or digit", i, volume.Name)
		}
		if err := validateMountPath(fmt.Sprintf("volumes[%d].target", i), volume.Target); err != nil {
			return err
		}
		// The socket path is reserved also when it is not mounted, so enabling it cannot create a conflict.
		for _, reserved := range []string{jobWorkspaceDst, jobDockerSocketDst} {
			if pathContains(volume.Target, reserved) || pathContains(reserved, volume.Target) {
				return fmt.Errorf("volumes[%d].target %q overlaps %s, which the runner uses", i, volume.Target, reserved)
			}
		}
		if _, ok := targets[volume.Target]; ok {
			return fmt.Errorf("volumes[%d].target %q is used twice", i, volume.Target)
		}
		targets[volume.Target] = struct{}{}
	}
	return nil
}

// pathContains reports whether the clean absolute path is parent itself or lies below it.
func pathContains(parent, path string) bool {
	return path == parent || strings.HasPrefix(path, strings.TrimSuffix(parent, "/")+"/")
}

// volumeMountArgs returns the --mount flags of validated volumes. type=volume makes Docker
// refuse a host path as the source.
func volumeMountArgs(volumes []VolumeConfig) []string {
	args := make([]string, 0, 2*len(volumes))
	for _, volume := range volumes {
		args = append(args, "--mount", "type=volume,source="+volume.Name+",target="+volume.Target)
	}
	return args
}

// Package containerrun builds the hardening flags of a container that the bridge runs for a
// build step or an agent. Every such launcher uses the same policy type, so the flags are defined once.
package containerrun

import "fmt"

// Policy is the hardening applied to one container.
type Policy struct {
	// Keep leaves the container in place after it exits.
	Keep bool
	// Network is the Docker network mode, for example "none" or "bridge".
	Network string
	// ReadOnly mounts the root filesystem read-only. Writable paths must come from Tmpfs or mounts.
	ReadOnly bool
	// User is the uid:gid the process runs as. Empty keeps the image user.
	User string
	// PidsLimit caps the number of processes in the container. Zero means no limit.
	PidsLimit int
	// Memory caps container memory, for example "2g". Empty means no limit.
	Memory string
	// CPUs caps CPU usage, for example "2". Empty means no limit.
	CPUs string
	// Tmpfs lists tmpfs mounts in Docker's "path:options" form.
	Tmpfs []string
}

// Flags returns the docker run flags of the policy. Containers are removed on exit unless Keep is
// true; every container drops capabilities and forbids privilege gain.
func (p Policy) Flags() []string {
	args := []string{"--cap-drop=ALL", "--security-opt=no-new-privileges"}
	if !p.Keep {
		args = append([]string{"--rm"}, args...)
	}
	if p.Network != "" {
		args = append(args, "--network="+p.Network)
	}
	if p.ReadOnly {
		args = append(args, "--read-only")
	}
	if p.User != "" {
		args = append(args, "--user="+p.User)
	}
	if p.PidsLimit > 0 {
		args = append(args, fmt.Sprintf("--pids-limit=%d", p.PidsLimit))
	}
	if p.Memory != "" {
		args = append(args, "--memory="+p.Memory)
	}
	if p.CPUs != "" {
		args = append(args, "--cpus="+p.CPUs)
	}
	for _, mount := range p.Tmpfs {
		args = append(args, "--tmpfs="+mount)
	}
	return args
}

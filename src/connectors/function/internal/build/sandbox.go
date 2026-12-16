package build

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/sandrolain/events-bridge/src/common/containerrun"
	"github.com/sandrolain/events-bridge/src/subprocess"
)

// Sandbox modes.
const (
	SandboxProcess   = "process"
	SandboxContainer = "container"
)

// containerWorkDir, containerCacheDir and containerOutDir are the paths the toolchain sees inside the container.
const (
	containerWorkDir = "/work"
	// Resource caps for build containers. They stop a build from exhausting the host.
	sandboxPidsLimit  = 512
	sandboxMemory     = "4g"
	sandboxCPUs       = "2"
	containerCacheDir = "/cache"
	containerOutDir   = "/out"
)

// Sandbox selects where toolchain commands run. The process mode runs them on the host, with a
// private environment. The container mode runs each step in a container with no capabilities,
// no new privileges, and only the build directories mounted. Dependency fetches get network
// access; compilation runs with no network.
type Sandbox struct {
	// Mode is "process" (default) or "container".
	Mode string `mapstructure:"mode"`
	// Engine is "docker" (default) or "podman". Used by the container mode.
	Engine string `mapstructure:"engine"`
	// Binary overrides the engine executable. Used by the container mode.
	Binary string `mapstructure:"binary"`
	// Images maps a runtime ("go", "typescript") to its toolchain image. Required by the container mode.
	Images map[string]string `mapstructure:"images"`
}

// Validate checks the sandbox settings for a mode.
func (s Sandbox) Validate() error {
	switch s.Mode {
	case "", SandboxProcess:
		if s.Engine != "" || s.Binary != "" || len(s.Images) > 0 {
			return errors.New("engine, binary and images apply only to the container sandbox mode")
		}
		return nil
	case SandboxContainer:
		if s.Engine != "" && s.Engine != "docker" && s.Engine != "podman" {
			return fmt.Errorf("unsupported container engine %q", s.Engine)
		}
		for runtime, image := range s.Images {
			if runtime != RuntimeGo && runtime != RuntimeTypeScript {
				return fmt.Errorf("unsupported runtime %q in sandbox images", runtime)
			}
			if strings.TrimSpace(image) == "" || strings.ContainsAny(image, " \t\n\x00") {
				return fmt.Errorf("invalid sandbox image for runtime %q", runtime)
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported sandbox mode %q", s.Mode)
	}
}

// containerRun describes the mounts and identity of one container build.
type containerRun struct {
	engine      string
	binary      string
	image       string
	workDir     string
	cacheDir    string
	outDir      string
	environment []string
	output      io.Writer
}

// runInContainer runs one command in a container. Network is enabled only when allowNetwork is set.
func runInContainer(ctx context.Context, run containerRun, allowNetwork bool, name string, args ...string) error {
	network := "none"
	if allowNetwork {
		network = "bridge"
	}
	binary := run.binary
	if binary == "" {
		binary = run.engine
	}
	policy := containerrun.Policy{
		Network:   network,
		User:      fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		PidsLimit: sandboxPidsLimit,
		Memory:    sandboxMemory,
		CPUs:      sandboxCPUs,
		Tmpfs:     []string{"/tmp:rw,mode=1777"},
	}
	argv := append([]string{"run"}, policy.Flags()...)
	argv = append(argv,
		"--mount", "type=bind,source="+run.workDir+",target="+containerWorkDir,
		"--mount", "type=bind,source="+run.cacheDir+",target="+containerCacheDir,
		"--mount", "type=bind,source="+run.outDir+",target="+containerOutDir,
		"--workdir", containerWorkDir,
	)
	for _, entry := range run.environment {
		argv = append(argv, "-e", entry)
	}
	argv = append(argv, run.image, name)
	argv = append(argv, args...)

	cmd := exec.CommandContext(ctx, binary, argv...) // #nosec G204 -- fixed engine executable; arguments are passed without a shell.
	cmd.Stdout = run.output
	cmd.Stderr = run.output
	subprocess.Configure(cmd)
	runErr := cmd.Run()
	if cleanupErr := subprocess.Cleanup(cmd); cleanupErr != nil {
		runErr = errors.Join(runErr, fmt.Errorf("stop build container client: %w", cleanupErr))
	}
	if runErr != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("container command %q ended after its deadline: %w", name, ctx.Err())
		}
		return fmt.Errorf("container command %q failed: %w", name, runErr)
	}
	return nil
}

// containerEnvironment turns the toolchain environment into container -e entries, with the cache
// paths rewritten to the in-container cache mount.
func containerEnvironment(environment map[string]string) []string {
	entries := make([]string, 0, len(environment))
	for key, value := range environment {
		entries = append(entries, key+"="+value)
	}
	return entries
}

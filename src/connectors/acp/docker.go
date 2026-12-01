package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

func resolveDockerContext(ctx context.Context, binary, configured string, env []string) (string, error) {
	name := strings.TrimSpace(configured)
	if name == "" {
		output, err := runDockerLocal(ctx, binary, env, "context", "show")
		if err != nil {
			return "", fmt.Errorf("resolve active Docker context: %w", err)
		}
		name = strings.TrimSpace(string(output))
	}
	if name == "" || strings.ContainsAny(name, "\x00\r\n") {
		return "", fmt.Errorf("docker context name is empty or invalid")
	}
	output, err := runDockerLocal(ctx, binary, env, "context", "inspect", "--format", "{{.Name}}", name)
	if err != nil {
		return "", fmt.Errorf("resolve Docker context %q: %w", name, err)
	}
	if strings.TrimSpace(string(output)) != name {
		return "", fmt.Errorf("docker context inspection returned an unexpected name for %q", name)
	}
	return name, nil
}

func checkDockerDaemon(ctx context.Context, binary, contextName string, env []string) error {
	_, err := runDockerLocal(ctx, binary, env, "--context", contextName, "info", "--format", "{{.ServerVersion}}")
	if err != nil {
		return fmt.Errorf("docker daemon for context %q is unavailable: %w", contextName, err)
	}
	return nil
}

func resolveDockerPlatform(ctx context.Context, binary, contextName string, env []string) (string, error) {
	output, err := runDockerLocal(ctx, binary, env, "--context", contextName, "info", "--format", "{{.Architecture}}")
	if err != nil {
		return "", fmt.Errorf("resolve docker daemon architecture for context %q: %w", contextName, err)
	}
	architecture := strings.ToLower(strings.TrimSpace(string(output)))
	switch architecture {
	case "aarch64", "arm64":
		return "linux/arm64", nil
	case "x86_64", "amd64":
		return "linux/amd64", nil
	default:
		return "", fmt.Errorf("unsupported docker daemon architecture %q", architecture)
	}
}

func runDockerLocal(ctx context.Context, binary string, env []string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, binary, args...) // #nosec G204,G702 -- deployment configuration selects the Docker CLI/context; exec avoids shell parsing.
	cmd.Env = env
	cmd.Dir = "/"
	var output boundedCommandOutput
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Run(); err != nil {
		if output.err != nil {
			return nil, fmt.Errorf("%w (output truncated)", err)
		}
		return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(output.String()))
	}
	return output.Bytes(), nil
}

type boundedCommandOutput struct {
	bytes.Buffer
	err error
}

func (b *boundedCommandOutput) Write(p []byte) (int, error) {
	if b.Len()+len(p) > 16<<10 {
		remaining := (16 << 10) - b.Len()
		if remaining > 0 {
			_, _ = b.Buffer.Write(p[:remaining])
		}
		b.err = fmt.Errorf("docker command output exceeds 16384 bytes")
		return len(p), nil
	}
	return b.Buffer.Write(p)
}

func copilotDockerArgs(contextName, image, goos, containerName, platform string) []string {
	args := []string{
		"--context", contextName, "run", "--rm", "--interactive",
		"--name", containerName,
		"--platform", platform,
		"--read-only", "--user", "10001:10001", "--workdir", "/tmp",
		"--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--pids-limit=256", "--memory=2g", "--cpus=2",
		"--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=512m,uid=10001,gid=10001",
		"--tmpfs", "/home/copilot:rw,nosuid,nodev,size=1g,uid=10001,gid=10001",
		"--network=bridge", "--env", "GH_TOKEN", "--env", "HOME=/home/copilot",
	}
	if goos == "linux" {
		args = append(args, "--add-host", "host.docker.internal:host-gateway")
	}
	return append(args, "--entrypoint", "copilot", image, "--acp")
}

func mcpHostForDockerContext(contextName, goos string) string {
	if goos == "darwin" && (contextName == "colima" || strings.HasPrefix(contextName, "colima-")) {
		return "host.lima.internal"
	}
	return "host.docker.internal"
}

func newContainerName() (string, error) {
	var id [12]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("create ACP container name: %w", err)
	}
	return "events-bridge-acp-" + hex.EncodeToString(id[:]), nil
}

func stopDockerContainer(binary, contextName, containerName string, env []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := runDockerLocal(ctx, binary, env, "--context", contextName, "stop", "--time", "2", containerName); err != nil {
		// A normally exited --rm container is already absent; all other failures are surfaced to the caller.
		if strings.Contains(strings.ToLower(err.Error()), "no such container") {
			return nil
		}
		return err
	}
	return nil
}

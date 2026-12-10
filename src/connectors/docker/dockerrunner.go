package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
)

const dockerLogLimit = 16 << 10

type RunnerConfig struct {
	Image         string        `mapstructure:"image" validate:"required"`
	Command       []string      `mapstructure:"command" validate:"required,min=1,dive,required"`
	DockerBinary  string        `mapstructure:"dockerBinary" default:"docker"`
	DockerContext string        `mapstructure:"dockerContext"`
	Timeout       time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
	WorkingDir    string        `mapstructure:"workingDir" default:"/workspace"`
	CaptureOutput bool          `mapstructure:"captureOutput"`
}

type DockerRunner struct{ cfg *RunnerConfig }

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if strings.TrimSpace(cfg.Image) == "" || len(cfg.Command) == 0 || strings.TrimSpace(cfg.Command[0]) == "" {
		return nil, errors.New("docker runner requires image and command")
	}
	if cfg.DockerBinary == "" {
		cfg.DockerBinary = "docker"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Minute
	}
	if cfg.WorkingDir == "" {
		cfg.WorkingDir = "/workspace"
	}
	if !path.IsAbs(cfg.WorkingDir) || path.Clean(cfg.WorkingDir) != cfg.WorkingDir || (cfg.WorkingDir != "/workspace" && !strings.HasPrefix(cfg.WorkingDir, "/workspace/")) {
		return nil, fmt.Errorf("workingDir must be a clean path under /workspace")
	}
	return &DockerRunner{cfg: cfg}, nil
}

func (r *DockerRunner) RequiresWorkspace() bool { return true }

func (r *DockerRunner) RequiresNeutralWorkspace() bool { return true }

func (r *DockerRunner) Process(parent context.Context, input *message.RunnerInput) (runErr error) {
	logger := connectors.LoggerFromContext(parent)
	w := input.GetWorkspace()
	if w == nil {
		return errors.New("docker runner requires an attached workspace")
	}
	if err := parent.Err(); err != nil {
		return err
	}
	name, err := dockerContainerName()
	if err != nil {
		return err
	}
	args := make([]string, 0, len(r.cfg.Command)+14)
	if r.cfg.DockerContext != "" {
		args = append(args, "--context", r.cfg.DockerContext)
	}
	args = append(args, "run", "--name", name, "--mount", "type=bind,source="+w.Dir()+",target=/workspace", "--workdir", r.cfg.WorkingDir, r.cfg.Image)
	args = append(args, r.cfg.Command...)
	logger.Info("starting Docker deploy job", "image", r.cfg.Image)
	ctx, cancel := context.WithTimeout(parent, r.cfg.Timeout)
	defer cancel()
	output := &boundedDockerOutput{limit: dockerLogLimit}
	stdout, stderr := io.Writer(output), io.Writer(output)
	if capture := dashboard.CaptureFromContext(parent); capture != nil && r.cfg.CaptureOutput {
		stdout = io.MultiWriter(output, capture.Writer("stdout"))
		stderr = io.MultiWriter(output, capture.Writer("stderr"))
	}
	// #nosec G204 -- arguments are passed directly to the configured Docker CLI without a shell.
	cmd := exec.CommandContext(ctx, r.cfg.DockerBinary, args...)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmdErr := cmd.Run()
	if ctx.Err() != nil {
		cmdErr = errors.Join(cmdErr, fmt.Errorf("docker command stopped: %w", ctx.Err()))
	}
	input.AddMetadata("docker.output", output.String())
	if output.truncated {
		input.AddMetadata("docker.output_truncated", "true")
	}
	if cmdErr != nil {
		var exitErr *exec.ExitError
		if errors.As(cmdErr, &exitErr) {
			input.AddMetadata("docker.exit_code", fmt.Sprint(exitErr.ExitCode()))
		}
		runErr = fmt.Errorf("docker runner command failed: %w", cmdErr)
		logger.Error("Docker deploy job failed", "error", runErr)
	} else {
		input.AddMetadata("docker.exit_code", "0")
		logger.Info("Docker deploy job succeeded")
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cleanupCancel()
	cleanupArgs := make([]string, 0, 4)
	if r.cfg.DockerContext != "" {
		cleanupArgs = append(cleanupArgs, "--context", r.cfg.DockerContext)
	}
	cleanupArgs = append(cleanupArgs, "rm", "-f", name)
	cleanupOutput := &boundedDockerOutput{limit: dockerLogLimit}
	// #nosec G204 -- cleanup invokes the configured Docker CLI with a generated container name.
	cleanup := exec.CommandContext(cleanupCtx, r.cfg.DockerBinary, cleanupArgs...)
	cleanup.Stdout, cleanup.Stderr = cleanupOutput, cleanupOutput
	if err := cleanup.Run(); err != nil {
		outputText := strings.ToLower(cleanupOutput.String())
		if cleanupCtx.Err() != nil || !strings.Contains(outputText, "no such container") {
			runErr = errors.Join(runErr, fmt.Errorf("remove Docker container %s: %w: %s", name, errors.Join(err, cleanupCtx.Err()), cleanupOutput.String()))
			logger.Warn("could not remove Docker container", "container", name, "error", err)
		}
	}
	return runErr
}

func dockerContainerName() (string, error) {
	var id [12]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("create Docker container identifier: %w", err)
	}
	return "events-bridge-" + hex.EncodeToString(id[:]), nil
}

type boundedDockerOutput struct {
	bytes.Buffer
	limit     int
	truncated bool
}

func (b *boundedDockerOutput) Write(p []byte) (int, error) {
	n := len(p)
	remaining := b.limit - b.Len()
	if remaining > 0 {
		if len(p) > remaining {
			_, _ = b.Buffer.Write(p[:remaining])
			b.truncated = true
		} else {
			_, _ = b.Buffer.Write(p)
		}
	} else if n > 0 {
		b.truncated = true
	}
	return n, nil
}

func (r *DockerRunner) Close() error { return nil }

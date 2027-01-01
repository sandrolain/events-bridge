package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"path"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/sandrolain/events-bridge/src/common/logbound"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	dockerLogLimit     = 16 << 10
	defaultOwner       = "events-bridge"
	defaultDaemonSock  = "/var/run/docker.sock"
	jobDockerSocketDst = "/var/run/docker.sock"
	jobWorkspaceDst    = "/workspace"
)

type RunnerConfig struct {
	Image         string   `mapstructure:"image" validate:"required"`
	Command       []string `mapstructure:"command" validate:"required,min=1,dive,required"`
	DockerBinary  string   `mapstructure:"dockerBinary" default:"docker"`
	DockerContext string   `mapstructure:"dockerContext"`
	// DockerHost selects the Docker daemon, for example tcp://docker-dind:2375. It is passed as --host.
	DockerHost string `mapstructure:"dockerHost"`
	// Owner labels the containers of this bridge. Containers with the same owner are removed at startup,
	// so each bridge instance sharing a daemon needs its own owner.
	Owner string `mapstructure:"owner" default:"events-bridge"`
	// AllowedImages restricts Image to exact names or path.Match patterns. Empty allows any image.
	AllowedImages []string `mapstructure:"allowedImages"`
	// MountDockerSocket mounts DaemonSocket of the daemon host into the job as /var/run/docker.sock,
	// so the job can start containers through the same daemon (for example Testcontainers).
	MountDockerSocket bool `mapstructure:"mountDockerSocket"`
	// DaemonSocket is the socket path on the Docker daemon host, not on the bridge host.
	DaemonSocket  string        `mapstructure:"daemonSocket" default:"/var/run/docker.sock"`
	Timeout       time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
	WorkingDir    string        `mapstructure:"workingDir" default:"/workspace"`
	CaptureOutput bool          `mapstructure:"captureOutput"`
	// Volumes are named volumes of the Docker daemon that keep data between jobs, for example a tool cache.
	Volumes []VolumeConfig `mapstructure:"volumes" validate:"dive"`
}

// VolumeConfig mounts one named volume into the job.
type VolumeConfig struct {
	Name   string `mapstructure:"name" validate:"required"`
	Target string `mapstructure:"target" validate:"required"`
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
	if cfg.Owner == "" {
		cfg.Owner = defaultOwner
	}
	if err := validateLabelValue("owner", cfg.Owner); err != nil {
		return nil, err
	}
	if cfg.DaemonSocket == "" {
		cfg.DaemonSocket = defaultDaemonSock
	}
	if err := validateMountPath("daemonSocket", cfg.DaemonSocket); err != nil {
		return nil, err
	}
	if err := validateVolumes(cfg.Volumes); err != nil {
		return nil, err
	}
	if cfg.DockerHost != "" && strings.IndexFunc(cfg.DockerHost, unicode.IsSpace) >= 0 {
		return nil, errors.New("dockerHost must not contain whitespace")
	}
	if len(cfg.AllowedImages) > 0 && !imageAllowed(cfg.Image, cfg.AllowedImages) {
		return nil, fmt.Errorf("image %q is not listed in allowedImages", cfg.Image)
	}
	runner := &DockerRunner{cfg: cfg}
	if err := runner.ensureOwnedContainersRemoved(context.Background()); err != nil {
		slog.Default().Warn("could not remove containers left by a previous run", "owner", cfg.Owner, "error", err)
	}
	return runner, nil
}

// cleanupKey identifies the containers a cleanup may remove: the Docker CLI, the daemon selection and the owner.
type cleanupKey struct {
	binary, context, host, owner string
}

// ownedCleanups holds one *sync.Once for each cleanupKey used by this process.
var ownedCleanups sync.Map

// ensureOwnedContainersRemoved removes the containers left by earlier processes, once per cleanupKey,
// even when the removal fails: later, a container with this owner can be a running job of another
// pipeline. A concurrent runner waits for the end of the cleanup, so no job starts during it.
func (r *DockerRunner) ensureOwnedContainersRemoved(ctx context.Context) error {
	key := cleanupKey{binary: r.cfg.DockerBinary, context: r.cfg.DockerContext, host: r.cfg.DockerHost, owner: r.cfg.Owner}
	value, _ := ownedCleanups.LoadOrStore(key, new(sync.Once))
	once, ok := value.(*sync.Once)
	if !ok {
		return fmt.Errorf("unexpected cleanup state %T", value)
	}
	var err error
	once.Do(func() { err = r.removeOwnedContainers(ctx) })
	return err
}

func imageAllowed(image string, allowed []string) bool {
	for _, pattern := range allowed {
		if ok, err := path.Match(pattern, image); err == nil && ok {
			return true
		}
	}
	return false
}

func validateLabelValue(name, value string) error {
	if value == "" || strings.ContainsAny(value, ", =") || strings.IndexFunc(value, unicode.IsControl) >= 0 {
		return fmt.Errorf("%s must be a non-empty label value without commas, spaces, '=' or control characters", name)
	}
	return nil
}

// validateMountPath rejects paths that would change the meaning of a --mount option.
// bindMountArgs returns the --mount flag for a read-write bind mount. Both paths are validated,
// and each value is one argument element, so no path can add mount options.
func bindMountArgs(source, target string) ([]string, error) {
	if err := validateMountPath("mount source", source); err != nil {
		return nil, err
	}
	if err := validateMountPath("mount target", target); err != nil {
		return nil, err
	}
	return []string{"--mount", "type=bind,source=" + source + ",target=" + target}, nil
}

func validateMountPath(name, value string) error {
	if !path.IsAbs(value) || path.Clean(value) != value {
		return fmt.Errorf("%s must be an absolute, clean path", name)
	}
	if strings.ContainsAny(value, ",") || strings.IndexFunc(value, unicode.IsControl) >= 0 {
		return fmt.Errorf("%s contains a comma or control character, which Docker mount options cannot express", name)
	}
	return nil
}

func (r *DockerRunner) RequiresWorkspace() bool { return true }

func (r *DockerRunner) RequiresNeutralWorkspace() bool { return true }

// dockerArgs prefixes the daemon selection flags to a Docker CLI command.
func (r *DockerRunner) dockerArgs(args ...string) []string {
	prefix := make([]string, 0, len(args)+4)
	if r.cfg.DockerContext != "" {
		prefix = append(prefix, "--context", r.cfg.DockerContext)
	}
	if r.cfg.DockerHost != "" {
		prefix = append(prefix, "--host", r.cfg.DockerHost)
	}
	return append(prefix, args...)
}

func (r *DockerRunner) Process(parent context.Context, input *message.RunnerInput) (runErr error) {
	logger := connectors.LoggerFromContext(parent)
	w := input.GetWorkspace()
	if w == nil {
		return errors.New("docker runner requires an attached workspace")
	}
	if err := parent.Err(); err != nil {
		return err
	}
	source := w.Dir()
	if err := validateMountPath("workspace directory", source); err != nil {
		return err
	}
	name, err := dockerContainerName()
	if err != nil {
		return err
	}
	runArgs := []string{"run", "--name", name,
		"--label", "events-bridge.owner=" + r.cfg.Owner,
		"--label", "events-bridge.run=" + name,
	}
	workspaceMount, err := bindMountArgs(source, jobWorkspaceDst)
	if err != nil {
		return err
	}
	runArgs = append(runArgs, workspaceMount...)
	if r.cfg.MountDockerSocket {
		socketMount, err := bindMountArgs(r.cfg.DaemonSocket, jobDockerSocketDst)
		if err != nil {
			return err
		}
		runArgs = append(runArgs, socketMount...)
	}
	runArgs = append(runArgs, volumeMountArgs(r.cfg.Volumes)...)
	runArgs = append(runArgs, "--workdir", r.cfg.WorkingDir, r.cfg.Image)
	runArgs = append(runArgs, r.cfg.Command...)
	args := r.dockerArgs(runArgs...)
	logger.Info("starting Docker deploy job", "image", r.cfg.Image)
	ctx, cancel := context.WithTimeout(parent, r.cfg.Timeout)
	defer cancel()
	output := &boundedDockerOutput{limit: dockerLogLimit}
	stdout, stderr := io.Writer(output), io.Writer(output)
	if sink := connectors.LogSinkFromContext(parent); sink != nil && r.cfg.CaptureOutput {
		budget := logbound.NewBudget(logbound.DefaultMaxBytes, logbound.DefaultMaxLines, nil)
		stdout = io.MultiWriter(output, budget.Writer(sink.Writer("stdout")))
		stderr = io.MultiWriter(output, budget.Writer(sink.Writer("stderr")))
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
	cleanupOutput := &boundedDockerOutput{limit: dockerLogLimit}
	// -v removes the anonymous volumes of the container. Docker keeps the named ones.
	// #nosec G204 -- cleanup invokes the configured Docker CLI with a generated container name.
	cleanup := exec.CommandContext(cleanupCtx, r.cfg.DockerBinary, r.dockerArgs("rm", "-f", "-v", name)...)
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

// removeOwnedContainers removes containers labelled with this runner's owner. It runs at startup,
// before any job of the key starts, so it only removes containers left by earlier processes.
func (r *DockerRunner) removeOwnedContainers(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	// #nosec G204 -- fixed Docker CLI subcommands with a validated owner label.
	listOutput, err := exec.CommandContext(ctx, r.cfg.DockerBinary, r.dockerArgs("ps", "-aq", "--filter", "label=events-bridge.owner="+r.cfg.Owner)...).Output()
	if err != nil {
		return fmt.Errorf("list owned containers: %w", err)
	}
	ids := strings.Fields(string(listOutput))
	if len(ids) == 0 {
		return nil
	}
	// #nosec G204 -- container IDs come from the Docker CLI listing above.
	if err := exec.CommandContext(ctx, r.cfg.DockerBinary, r.dockerArgs(append([]string{"rm", "-f", "-v"}, ids...)...)...).Run(); err != nil {
		return fmt.Errorf("remove owned containers: %w", err)
	}
	return nil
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

package functionmanager

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/common/containerrun"
	"github.com/sandrolain/events-bridge/src/connectors"
)

const (
	functionLabelPrefix = "events-bridge.function."
	functionSocketPath  = "/run/function/f.sock"
)

// Function is the configuration of one function: how its image is built and how its container runs.
type Function struct {
	Owner, Name, Dockerfile string
	Env                     map[string]string
	Network, Memory, CPUs   string
	PidsLimit               int
	Volume, SocketDir       string
	BuildTimeout            time.Duration
	ReadyTimeout            time.Duration
}

// Version is one running container of a function.
type Version struct {
	ID, Container, Image, Revision, Socket string
}

// Validate checks the configuration before any image is built or container started.
func (fn Function) Validate() error {
	if err := ValidateName(fn.Owner); err != nil {
		return fmt.Errorf("invalid function owner: %w", err)
	}
	if err := ValidateName(fn.Name); err != nil {
		return fmt.Errorf("invalid function name: %w", err)
	}
	if !filepath.IsAbs(fn.SocketDir) || filepath.Clean(fn.SocketDir) != fn.SocketDir {
		return fmt.Errorf("socket directory must be absolute and clean: %q", fn.SocketDir)
	}
	if fn.BuildTimeout <= 0 || fn.ReadyTimeout <= 0 {
		return errors.New("build and ready timeouts must be positive")
	}
	if fn.PidsLimit <= 0 {
		return errors.New("pids limit must be positive")
	}
	if _, ok := fn.Env["SOCKET"]; ok {
		return errors.New("environment variable SOCKET is reserved")
	}
	for _, key := range sortedKeys(fn.Env) {
		if !validEnvName(key) {
			return fmt.Errorf("invalid or reserved environment variable name %q", key)
		}
	}
	if len(filepath.Join(fn.SocketDir, fn.Name, "12345678", "f.sock")) > 103 {
		return errors.New("function socket path exceeds the 103-byte Unix socket limit")
	}
	if fn.Network == "host" || strings.HasPrefix(fn.Network, "container:") {
		return fmt.Errorf("unsupported function network %q", fn.Network)
	}
	return nil
}

// BuildVersion builds the image of a source snapshot and returns its name.
func BuildVersion(ctx context.Context, engine Engine, fn Function, snapshot connectors.BuildSnapshot) (string, error) {
	if err := fn.Validate(); err != nil {
		return "", err
	}
	if err := PrepareContext(snapshot.Directory, fn.Dockerfile); err != nil {
		return "", err
	}
	revision := revisionTag(snapshot.Revision)
	dockerfile, err := os.ReadFile(filepath.Join(snapshot.Directory, fn.Dockerfile))
	if err != nil {
		return "", fmt.Errorf("read Dockerfile: %w", err)
	}
	dockerfileHash := sha256.Sum256(dockerfile)
	image := fmt.Sprintf("events-bridge-function/%s/%s:%s-%x", fn.Owner, fn.Name, revision, dockerfileHash[:4])
	buildCtx, cancel := context.WithTimeout(ctx, fn.BuildTimeout)
	defer cancel()
	if err := engine.Build(buildCtx, BuildRequest{
		ContextDir: snapshot.Directory,
		Dockerfile: fn.Dockerfile,
		Image:      image,
		Labels:     labels(fn.Owner, fn.Name, snapshot.Revision, "", ""),
	}); err != nil {
		return "", fmt.Errorf("build function image %s: %w", image, err)
	}
	return image, nil
}

// StartVersion starts a container and returns once its socket accepts a connection. A version that
// fails leaves no container or directory behind, and the error holds its last log lines.
func StartVersion(ctx context.Context, engine Engine, fn Function, image, revision string) (Version, error) {
	if err := fn.Validate(); err != nil {
		return Version{}, err
	}
	id, err := randomID()
	if err != nil {
		return Version{}, fmt.Errorf("create function version ID: %w", err)
	}
	containerName := fmt.Sprintf("eb-fn-%s-%s-%s", fn.Owner, fn.Name, id)
	versionDir := filepath.Join(fn.SocketDir, fn.Name, id)
	socket := filepath.Join(versionDir, "f.sock")
	if err := os.MkdirAll(versionDir, 0o700); err != nil {
		return Version{}, fmt.Errorf("create function socket directory: %w", err)
	}
	uid, gid := os.Getuid(), os.Getgid()
	user := fmt.Sprintf("%d:%d", uid, gid)
	if uid == 0 {
		user = "1000:1000"
		if err := os.Chown(versionDir, 1000, 1000); err != nil {
			cleanupErr := os.RemoveAll(versionDir)
			return Version{}, errors.Join(fmt.Errorf("set function socket directory owner: %w", err), cleanupErr)
		}
	}
	configHash := configDigest(fn)
	containerLabels := labels(fn.Owner, fn.Name, revision, id, configHash)
	env := make(map[string]string, len(fn.Env)+1)
	for key, value := range fn.Env {
		env[key] = value
	}
	env["SOCKET"] = functionSocketPath
	network := fn.Network
	if network == "" {
		network = "none"
	}
	version := Version{ID: id, Container: containerName, Image: image, Revision: revision, Socket: socket}
	cleanup := func() error {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		removeErr := engine.Remove(cleanupCtx, containerName)
		if removeErr != nil {
			removeErr = fmt.Errorf("remove function container: %w", removeErr)
		}
		dirErr := os.RemoveAll(versionDir)
		if dirErr != nil {
			dirErr = fmt.Errorf("remove function socket directory: %w", dirErr)
		}
		return errors.Join(removeErr, dirErr)
	}
	startCtx, cancelStart := context.WithTimeout(ctx, fn.ReadyTimeout)
	defer cancelStart()
	// A CLI that is killed can leave a container that the engine creates after its removal, so a
	// cancellation waits for the end of this short command.
	deadline, _ := startCtx.Deadline()
	runCtx, cancelRun := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancelRun()
	if err := engine.Start(runCtx, StartRequest{
		Name: containerName, Image: image, Labels: containerLabels, Env: env,
		Policy: containerrun.Policy{Network: network, ReadOnly: true, User: user, PidsLimit: fn.PidsLimit, Memory: fn.Memory, CPUs: fn.CPUs},
		Volume: fn.Volume, VolumeSubpath: filepath.ToSlash(filepath.Join(fn.Name, id)), Target: "/run/function",
	}); err != nil {
		failure := withLogs(ctx, engine, containerName, fn.Env, fmt.Errorf("start function container: %w", err))
		failure = errors.Join(failure, cleanup())
		return Version{}, failure
	}
	if err := waitForSocket(startCtx, engine, containerName, socket); err != nil {
		failure := withLogs(ctx, engine, containerName, fn.Env, err)
		failure = errors.Join(failure, cleanup())
		return Version{}, failure
	}
	return version, nil
}

func waitForSocket(ctx context.Context, engine Engine, container, socket string) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		conn, err := net.DialTimeout("unix", socket, 100*time.Millisecond)
		if err == nil {
			if err := conn.Close(); err != nil {
				return fmt.Errorf("close function socket probe: %w", err)
			}
			return nil
		}
		inspect, inspectErr := engine.Inspect(ctx, container)
		if inspectErr == nil && !inspect.Running {
			return fmt.Errorf("function container exited before socket became ready (exit code %d)", inspect.ExitCode)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("function socket did not become ready: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func withLogs(ctx context.Context, engine Engine, container string, env map[string]string, cause error) error {
	logCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	secrets := make([]string, 0, len(env))
	for _, value := range env {
		secrets = append(secrets, value)
	}
	logs, err := engine.run(logCtx, nil, secrets, "logs", "--tail", "20", container)
	if err != nil {
		logs = "(logs unavailable: " + err.Error() + ")"
	}
	if ctx.Err() != nil {
		cause = errors.Join(cause, ctx.Err())
	}
	return fmt.Errorf("%w; last 20 container log lines:\n%s", cause, logs)
}

func labels(owner, name, revision, id, config string) map[string]string {
	// Never use events-bridge.owner: the docker runner removes containers with that label at startup.
	result := map[string]string{
		functionLabelPrefix + "owner":    owner,
		functionLabelPrefix + "name":     name,
		functionLabelPrefix + "revision": revision,
	}
	if id != "" {
		result[functionLabelPrefix+"version"] = id
		result[functionLabelPrefix+"config"] = config
	}
	return result
}

func revisionTag(revision string) string {
	decoded, err := hex.DecodeString(revision)
	if err == nil && len(decoded) >= 6 {
		return strings.ToLower(revision[:12])
	}
	hash := sha256.Sum256([]byte(revision))
	return hex.EncodeToString(hash[:6])
}

func configDigest(fn Function) string {
	network := fn.Network
	if network == "" {
		network = "none"
	}
	data, err := json.Marshal(struct {
		Env       map[string]string
		Network   string
		Memory    string
		CPUs      string
		PidsLimit int
	}{fn.Env, network, fn.Memory, fn.CPUs, fn.PidsLimit})
	if err != nil {
		return ""
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

func randomID() (string, error) {
	var id [4]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

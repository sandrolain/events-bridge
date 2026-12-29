// Package functionmanager provides the Docker CLI operations used to manage function containers.
package functionmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/common/containerrun"
	"github.com/sandrolain/events-bridge/src/subprocess"
)

const (
	outputLimit     = 16 << 10
	listOutputLimit = 1 << 20 // the output of list and inspect commands
	listLimit       = 200
	quietFlag       = "--quiet"
)

var (
	ErrNotFound      = errors.New("container not found")
	ErrImageNotFound = errors.New("image not found")
	envNameRE        = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

type Engine struct {
	Binary, Host, Context string
}

type BuildRequest struct {
	ContextDir, Dockerfile, Image string
	Labels                        map[string]string
}

type StartRequest struct {
	Name, Image                   string
	Labels, Env                   map[string]string
	Policy                        containerrun.Policy
	Volume, VolumeSubpath, Target string
}

type Container struct {
	Name, Image string
	Running     bool
	ExitCode    int
	Labels      map[string]string
}

// Image is a local image.
type Image struct {
	ID     string
	Tags   []string
	Labels map[string]string
}

type inspectResult struct {
	Name  string `json:"Name"`
	State struct {
		Running  bool `json:"Running"`
		ExitCode int  `json:"ExitCode"`
	} `json:"State"`
	Config struct {
		Image  string            `json:"Image"`
		Labels map[string]string `json:"Labels"`
	} `json:"Config"`
}

func (e Engine) Build(ctx context.Context, req BuildRequest) error {
	args := []string{"build", quietFlag, "--file", filepath.Join(req.ContextDir, req.Dockerfile), "--tag", req.Image}
	args = appendLabels(args, req.Labels)
	args = append(args, req.ContextDir)
	_, err := e.run(ctx, nil, nil, args...)
	return err
}

func (e Engine) Start(ctx context.Context, req StartRequest) error {
	args := []string{"run", "--detach", "--pull=never", "--log-driver=local", "--log-opt", "max-size=10m", "--log-opt", "max-file=3", "--name", req.Name}
	args = appendLabels(args, req.Labels)
	keys := sortedKeys(req.Env)
	secrets := make([]string, 0, len(keys))
	for _, key := range keys {
		if !validEnvName(key) {
			return fmt.Errorf("invalid or reserved environment variable name %q", key)
		}
		secrets = append(secrets, req.Env[key])
		args = append(args, "--env", key)
	}
	policy := req.Policy
	policy.Keep = true
	args = append(args, policy.Flags()...)
	for _, value := range []struct{ name, value string }{{"volume", req.Volume}, {"volume subpath", req.VolumeSubpath}, {"target", req.Target}} {
		if err := validateMountValue(value.name, value.value); err != nil {
			return err
		}
	}
	args = append(args, "--mount", "type=volume,source="+req.Volume+",volume-subpath="+req.VolumeSubpath+",target="+req.Target, req.Image)
	_, err := e.run(ctx, req.Env, secrets, args...)
	return err
}

// Ping checks that the engine answers.
func (e Engine) Ping(ctx context.Context) error {
	_, err := e.run(ctx, nil, nil, "version", "--format", "{{.Server.Version}}")
	return err
}

func (e Engine) Stop(ctx context.Context, name string, grace time.Duration) error {
	seconds := int(math.Ceil(grace.Seconds()))
	if seconds < 0 {
		seconds = 0
	}
	_, err := e.run(ctx, nil, nil, "stop", "--time", strconv.Itoa(seconds), name)
	return err
}

func (e Engine) Remove(ctx context.Context, name string) error {
	_, err := e.run(ctx, nil, nil, "rm", "--force", "--volumes", name)
	if isMissingContainer(err) {
		return nil
	}
	return err
}

func (e Engine) Logs(ctx context.Context, name string, lines int) (string, error) {
	return e.run(ctx, nil, nil, "logs", "--tail", strconv.Itoa(lines), name)
}

func (e Engine) Inspect(ctx context.Context, name string) (Container, error) {
	containers, err := e.inspectContainers(ctx, name)
	if isMissingContainer(err) {
		return Container{}, fmt.Errorf("%w: %s", ErrNotFound, err)
	}
	if err != nil {
		return Container{}, err
	}
	if len(containers) != 1 {
		return Container{}, fmt.Errorf("decode Docker container inspection: %d results", len(containers))
	}
	return containers[0], nil
}

// Containers returns every container, running or not, that has all the labels.
func (e Engine) Containers(ctx context.Context, labels map[string]string) ([]Container, error) {
	ids, err := e.list(ctx, []string{"ps", "--all", quietFlag, "--no-trunc"}, labels)
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	return e.inspectContainers(ctx, ids...)
}

// The environment of a container is never read, because it holds secret values.
func (e Engine) inspectContainers(ctx context.Context, names ...string) ([]Container, error) {
	format := `{"Name":{{json .Name}},"State":{"Running":{{.State.Running}},"ExitCode":{{.State.ExitCode}}},"Config":{"Image":{{json .Config.Image}},"Labels":{{json .Config.Labels}}}}`
	results, err := inspect[inspectResult](ctx, e, append([]string{"container", "inspect", "--format", format}, names...))
	if err != nil {
		return nil, err
	}
	containers := make([]Container, len(results))
	for i, result := range results {
		containers[i] = Container{
			Name: strings.TrimPrefix(result.Name, "/"), Image: result.Config.Image,
			Running: result.State.Running, ExitCode: result.State.ExitCode, Labels: result.Config.Labels,
		}
	}
	return containers, nil
}

// ImageLabels returns the labels of a local image, or ErrImageNotFound.
func (e Engine) ImageLabels(ctx context.Context, reference string) (map[string]string, error) {
	output, err := e.runStdout(ctx, nil, nil, "image", "inspect", "--format", "{{json .Config.Labels}}", reference)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "no such image") {
		return nil, fmt.Errorf("%w: %s", ErrImageNotFound, reference)
	}
	if err != nil {
		return nil, err
	}
	var labels map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(output)), &labels); err != nil {
		return nil, fmt.Errorf("decode Docker image inspection: %w", err)
	}
	return labels, nil
}

// Images returns the local images that have all the labels.
func (e Engine) Images(ctx context.Context, labels map[string]string) ([]Image, error) {
	ids, err := e.list(ctx, []string{"images", quietFlag, "--no-trunc"}, labels)
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	format := `{"ID":{{json .Id}},"Tags":{{json .RepoTags}},"Labels":{{json .Config.Labels}}}`
	return inspect[Image](ctx, e, append([]string{"image", "inspect", "--format", format}, ids...))
}

// RemoveImage removes a reference or an untagged image. It never forces: an image in use stays.
func (e Engine) RemoveImage(ctx context.Context, reference string) error {
	_, err := e.run(ctx, nil, nil, "rmi", reference)
	return err
}

// list returns the identifiers that a list command prints for the labels. It reads one short batch,
// bounded by the output limit, so the rest is found the next time.
func (e Engine) list(ctx context.Context, args []string, labels map[string]string) ([]string, error) {
	for _, key := range sortedKeys(labels) {
		args = append(args, "--filter", "label="+key+"="+labels[key])
	}
	output, err := e.runStdout(ctx, nil, nil, args...)
	if err != nil {
		return nil, err
	}
	var ids []string
	seen := make(map[string]bool)
	for _, id := range strings.Fields(output) {
		if len(ids) < listLimit && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// inspect decodes one JSON object for each line of an inspect command, one object at a time.
func inspect[T any](ctx context.Context, e Engine, args []string) ([]T, error) {
	output, err := e.runStdout(ctx, nil, nil, args...)
	if err != nil {
		return nil, err
	}
	var results []T
	decoder := json.NewDecoder(strings.NewReader(output))
	for decoder.More() {
		var result T
		if err := decoder.Decode(&result); err != nil {
			return nil, fmt.Errorf("decode Docker inspection: %w", err)
		}
		results = append(results, result)
	}
	return results, nil
}

func (e Engine) run(ctx context.Context, configuredEnv map[string]string, secrets []string, args ...string) (string, error) {
	return e.runCommand(ctx, configuredEnv, secrets, false, args...)
}

func (e Engine) runStdout(ctx context.Context, configuredEnv map[string]string, secrets []string, args ...string) (string, error) {
	return e.runCommand(ctx, configuredEnv, secrets, true, args...)
}

func (e Engine) runCommand(ctx context.Context, configuredEnv map[string]string, secrets []string, stdoutOnly bool, args ...string) (string, error) {
	binary := e.Binary
	if binary == "" {
		binary = "docker"
	}
	commandArgs := make([]string, 0, len(args)+4)
	if e.Host != "" {
		commandArgs = append(commandArgs, "--host", e.Host)
	}
	if e.Context != "" {
		commandArgs = append(commandArgs, "--context", e.Context)
	}
	commandArgs = append(commandArgs, args...)
	cmd := exec.CommandContext(ctx, binary, commandArgs...) //nolint:gosec // the Docker binary is configurable by the caller
	var stdout, stderr tailBuffer
	margin := 0
	for _, secret := range secrets {
		if len(secret) > margin {
			margin = len(secret)
		}
	}
	// Standard output read on its own is data to decode, so it keeps more than an error message.
	limit := outputLimit
	if stdoutOnly {
		limit = listOutputLimit
	}
	stdout.limit = limit + margin
	stderr.limit = outputLimit + margin
	cmd.Stdout = &stdout
	if stdoutOnly {
		cmd.Stderr = &stderr
	} else {
		cmd.Stderr = &stdout
	}
	var err error
	cmd.Env, err = commandEnv(configuredEnv)
	if err != nil {
		return "", err
	}
	subprocess.Configure(cmd)
	err = cmd.Run()
	err = errors.Join(err, subprocess.Cleanup(cmd))
	text := stdout.String()
	if err != nil && stdoutOnly {
		text += stderr.String()
	}
	secrets = sortedSecrets(secrets)
	text = redact(text, secrets)
	if err != nil {
		limit = outputLimit
	}
	if len(text) > limit {
		text = text[len(text)-limit:]
	}
	if err == nil {
		return text, nil
	}
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	return text, fmt.Errorf("docker command failed: %w: %s", err, text)
}

func commandEnv(configured map[string]string) ([]string, error) {
	environment := make(map[string]string)
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			environment[key] = value
		}
	}
	for key, value := range configured {
		if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, '\x00') {
			return nil, fmt.Errorf("invalid environment variable %q", key)
		}
		environment[key] = value
	}
	keys := sortedKeys(environment)
	result := make([]string, 0, len(keys))
	for _, key := range keys {
		result = append(result, key+"="+environment[key])
	}
	return result, nil
}

func sortedSecrets(secrets []string) []string {
	result := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		if secret != "" {
			result = append(result, secret)
		}
	}
	sort.Slice(result, func(i, j int) bool { return len(result[i]) > len(result[j]) })
	return result
}

func redact(text string, secrets []string) string {
	for _, secret := range secrets {
		text = strings.ReplaceAll(text, secret, "[REDACTED]")
	}
	return text
}

func appendLabels(args []string, labels map[string]string) []string {
	for _, key := range sortedKeys(labels) {
		args = append(args, "--label", key+"="+labels[key])
	}
	return args
}

func sortedKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func validEnvName(name string) bool {
	if !envNameRE.MatchString(name) || name == "HOME" || name == "PATH" || name == "GODEBUG" {
		return false
	}
	for _, prefix := range []string{"DOCKER_", "BUILDX_", "BUILDKIT_", "LD_"} {
		if strings.HasPrefix(name, prefix) {
			return false
		}
	}
	return true
}

func validateMountValue(name, value string) error {
	if value == "" {
		return fmt.Errorf("%s must not be empty", name)
	}
	if strings.ContainsRune(value, ',') || strings.IndexFunc(value, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
		return fmt.Errorf("%s contains a comma or control character", name)
	}
	if name == "volume subpath" && (!fs.ValidPath(value) || value == ".") {
		return fmt.Errorf("%s must be a clean relative path", name)
	}
	if name == "target" && (!filepath.IsAbs(value) || filepath.Clean(value) != value) {
		return fmt.Errorf("%s must be a clean absolute path", name)
	}
	return nil
}

func isMissingContainer(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "no such container")
}

type tailBuffer struct {
	data  []byte
	limit int
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	limit := b.limit
	if limit == 0 {
		limit = outputLimit
	}
	if len(p) >= limit {
		b.data = append(b.data[:0], p[len(p)-limit:]...)
		return n, nil
	}
	if overflow := len(b.data) + n - limit; overflow > 0 {
		copy(b.data, b.data[overflow:])
		b.data = b.data[:len(b.data)-overflow]
	}
	b.data = append(b.data, p...)
	return n, nil
}

func (b *tailBuffer) String() string { return string(b.data) }

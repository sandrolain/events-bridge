package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	acp "github.com/coder/acp-go-sdk"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/workspace"
)

const (
	acpModeDocker = "docker"
	acpModeLocal  = "local"
)

type RunnerConfig struct {
	Mode          string        `mapstructure:"mode"`
	Command       string        `mapstructure:"command"`
	Args          []string      `mapstructure:"args"`
	DockerBinary  string        `mapstructure:"dockerBinary"`
	DockerContext string        `mapstructure:"dockerContext"`
	Image         string        `mapstructure:"image"`
	GitHubToken   string        `mapstructure:"githubToken"` //nolint:gosec // resolved for the isolated child container
	Model         string        `mapstructure:"model"`
	Prompt        string        `mapstructure:"prompt" validate:"required"`
	Timeout       time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
	MaxOutput     int64         `mapstructure:"maxOutputBytes" default:"1048576" validate:"gt=0"`
	OutputMode    string        `mapstructure:"outputMode" validate:"omitempty,oneof=legacy explicit"`
}

type ACPRunner struct {
	connectors.FaultGuard
	cfg *RunnerConfig
}

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if cfg.Prompt == "" {
		return nil, errors.New("ACP prompt is required")
	}
	if cfg.OutputMode != "" && cfg.OutputMode != "legacy" && cfg.OutputMode != "explicit" {
		return nil, fmt.Errorf("unsupported ACP output mode %q; expected legacy or explicit", cfg.OutputMode)
	}
	if cfg.Mode == "" {
		cfg.Mode = acpModeDocker
	}
	switch cfg.Mode {
	case acpModeDocker:
		if cfg.DockerBinary == "" {
			cfg.DockerBinary = "docker"
		}
		if cfg.Image == "" {
			cfg.Image = "ghcr.io/github/copilot-cli:1.0.117@sha256:b0c9fef096b841c0ed1ad121b8d389b09eaf1f7995b40b0383668f523cc09146"
		}
	case acpModeLocal:
		if cfg.Command == "" {
			cfg.Command = "copilot"
		}
		if len(cfg.Args) == 0 {
			cfg.Args = []string{"--acp", "--disable-builtin-mcps", "--deny-tool=read", "--deny-tool=write", "--deny-tool=shell", "--allow-tool=event-artifacts"}
		}
	default:
		return nil, fmt.Errorf("unsupported ACP execution mode %q; expected docker or local", cfg.Mode)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Minute
	}
	if cfg.MaxOutput <= 0 {
		cfg.MaxOutput = 1 << 20
	}
	return &ACPRunner{cfg: cfg}, nil
}

//nolint:gocognit,gocyclo // This method owns and bounds the full ACP process/session lifecycle.
func (r *ACPRunner) Process(parent context.Context, input *message.RunnerInput) (processErr error) {
	if err := parent.Err(); err != nil {
		return err
	}
	w := input.GetWorkspace()
	if w == nil {
		return errors.New("ACP runner requires an attached workspace")
	}
	ctx, cancel := context.WithTimeout(parent, r.cfg.Timeout)
	defer cancel()

	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		return fmt.Errorf("ACP runner supports macOS and Linux, not %s", runtime.GOOS)
	}
	dockerEnv, err := acpEnvironment(os.Environ(), nil)
	if err != nil {
		return err
	}
	apiToken, err := secrets.Resolve(r.cfg.GitHubToken)
	if err != nil {
		return fmt.Errorf("resolve ACP githubToken: %w", err)
	}
	envOverrides := map[string]string{}
	if apiToken != "" {
		envOverrides["GH_TOKEN"] = apiToken
	}
	cmdEnv, err := acpEnvironment(os.Environ(), envOverrides)
	if err != nil {
		return err
	}
	var cmd *exec.Cmd
	var sessionCWD, mcpHost, mcpListenAddress string
	var disableMCPHostProtection bool
	var contextName, containerName string
	var cleanupProcess func() error
	switch r.cfg.Mode {
	case acpModeDocker:
		if apiToken == "" {
			return errors.New("ACP docker mode requires githubToken; configure a secret reference such as env:GITHUB_TOKEN")
		}
		contextName, err = resolveDockerContext(ctx, r.cfg.DockerBinary, r.cfg.DockerContext, dockerEnv)
		if err != nil {
			return err
		}
		if err := checkDockerDaemon(ctx, r.cfg.DockerBinary, contextName, dockerEnv); err != nil {
			return err
		}
		platform, err := resolveDockerPlatform(ctx, r.cfg.DockerBinary, contextName, dockerEnv)
		if err != nil {
			return err
		}
		containerName, err = newContainerName()
		if err != nil {
			return err
		}
		cmd = exec.CommandContext(ctx, r.cfg.DockerBinary, copilotDockerArgs(contextName, r.cfg.Image, runtime.GOOS, containerName, platform)...) // #nosec G204,G702 -- deployment configuration selects the Docker CLI/context; exec avoids shell parsing.
		cmd.Dir = os.TempDir()                                                                                                                    // Never give the Docker CLI the host workspace as its cwd.
		cmd.Env = cmdEnv
		sessionCWD = "/tmp"
		mcpHost = mcpHostForDockerContext(contextName, runtime.GOOS)
		mcpListenAddress = "0.0.0.0:0"
		disableMCPHostProtection = true
	case acpModeLocal:
		localDir, err := os.MkdirTemp("", "events-bridge-acp-local-")
		if err != nil {
			return fmt.Errorf("create local ACP working directory: %w", err)
		}
		cleanupProcess = func() error { return os.RemoveAll(localDir) }
		defer func() {
			if cleanupErr := cleanupProcess(); processErr == nil && cleanupErr != nil {
				processErr = fmt.Errorf("remove local ACP working directory: %w", cleanupErr)
			}
		}()
		cmd = exec.CommandContext(ctx, r.cfg.Command, r.cfg.Args...) // #nosec G204 -- command and arguments come from explicit ACP runner configuration; no shell is used.
		cmd.Dir = localDir
		cmd.Env = cmdEnv
		sessionCWD = localDir
		mcpHost = "127.0.0.1"
		mcpListenAddress = "127.0.0.1:0"
	default:
		return fmt.Errorf("unsupported ACP execution mode %q", r.cfg.Mode)
	}
	virtualRoot := w.VirtualRoot()
	mcpURL, token, stopMCP, err := startWorkspaceMCP(w, mcpHost, mcpListenAddress, disableMCPHostProtection, &r.FaultGuard)
	if err != nil {
		return err
	}
	defer func() {
		if cleanupErr := stopMCP(); processErr == nil && cleanupErr != nil {
			processErr = fmt.Errorf("stop event MCP server: %w", cleanupErr)
		}
	}()
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("open ACP stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("open ACP stdout: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ACP agent: %w", err)
	}
	if r.cfg.Mode == acpModeDocker {
		defer func() {
			if cleanupErr := stopDockerContainer(r.cfg.DockerBinary, contextName, containerName, dockerEnv); processErr == nil && cleanupErr != nil {
				processErr = fmt.Errorf("stop ACP container: %w", cleanupErr)
			}
		}()
	}
	waitCh := make(chan error, 1)
	go func() {
		defer r.Recover("ACP command waiter", func() { waitCh <- errors.New("ACP command waiter panicked") })
		waitCh <- cmd.Wait()
	}()

	client := &fileClient{output: limitedBuffer{limit: r.cfg.MaxOutput}}
	conn := acp.NewClientSideConnection(client, stdin, stdout)
	conn.SetLogger(nil)
	initialize, err := conn.Initialize(ctx, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersionNumber,
		ClientInfo:      &acp.Implementation{Name: "events-bridge", Version: "1"},
		ClientCapabilities: acp.ClientCapabilities{
			Meta:     acp.Meta{"github.com/copilot": json.RawMessage(`{"interactive":false}`)},
			Session:  &acp.ClientSessionCapabilities{ConfigOptions: &acp.SessionConfigOptionsCapabilities{}},
			Terminal: false,
		},
	})
	if err == nil && initialize.ProtocolVersion != acp.ProtocolVersionNumber {
		err = fmt.Errorf("unsupported ACP protocol version %d", initialize.ProtocolVersion)
	}
	if err == nil && !initialize.AgentCapabilities.McpCapabilities.Http {
		err = errors.New("ACP adapter does not support HTTP MCP servers")
	}
	var sessionID acp.SessionId
	if err == nil {
		var session acp.NewSessionResponse
		session, err = conn.NewSession(ctx, acp.NewSessionRequest{Cwd: sessionCWD, McpServers: []acp.McpServer{{Http: &acp.McpServerHttpInline{
			Name: "event-artifacts", Type: "http", Url: mcpURL,
			Headers: []acp.HttpHeader{{Name: "Authorization", Value: "Bearer " + token}},
		}}}})
		sessionID = session.SessionId
		if err == nil && r.cfg.Model != "" {
			err = setSessionModel(ctx, conn, sessionID, session.ConfigOptions, r.cfg.Model)
		}
	}
	var data []byte
	if err == nil {
		data, err = input.GetData()
	}
	if err == nil {
		// Credential metadata is not sent to the agent.
		meta, metaErr := message.MetadataWithoutCredentials(input)
		if metaErr != nil {
			err = metaErr
		} else {
			eventDataPrompt := "\n\nEvent data:\n" + string(data)
			if !utf8.Valid(data) {
				eventDataPrompt = "\n\nEvent data contains non-text bytes and is not embedded as text. Use read_event_payload and write_event_payload with the event-payload URI to read or replace the current pipeline bytes losslessly."
			}
			prompt := r.cfg.Prompt + eventDataPrompt + "\n\nEvent metadata:\n" + fmt.Sprint(meta) + "\n\nEvent artifact root: " + virtualRoot + "\nOriginal source data URI (read-only): " + w.EventDataURI() + "\nOriginal source data present: " + fmt.Sprint(w.HasEventData()) + "\nMutable current pipeline payload URI: " + w.EventPayloadURI() + "\nCurrent pipeline payload present: " + fmt.Sprint(w.HasPayload()) + "\nUse only the event-artifacts MCP tools to list, read, and write event files and payload. Use artifact URIs exactly as returned by the tools. Do not use ACP filesystem callbacks, shell, terminal, or other file tools. Return a concise summary of changes."
			_, err = conn.Prompt(ctx, acp.PromptRequest{
				SessionId: sessionID,
				Prompt:    []acp.ContentBlock{{Text: &acp.ContentBlockText{Type: "text", Text: prompt}}},
			})
		}
	}
	if err == nil {
		client.outputMu.Lock()
		data = append([]byte(nil), client.output.Bytes()...)
		outputErr := client.output.Err()
		client.outputMu.Unlock()
		if outputErr != nil {
			err = outputErr
		} else {
			err = finalizeACPOutput(ctx, w, input, data, r.cfg.MaxOutput, r.cfg.OutputMode)
		}
	}
	if sessionID != "" {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, closeErr := conn.CloseSession(closeCtx, acp.CloseSessionRequest{SessionId: sessionID})
		closeCancel()
		if err == nil && closeErr != nil {
			err = fmt.Errorf("close ACP session: %w", closeErr)
		}
	}
	if closeErr := stdin.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("close ACP stdin: %w", closeErr)
	}
	select {
	case waitErr := <-waitCh:
		if err == nil && waitErr != nil {
			err = fmt.Errorf("ACP agent exited: %w", waitErr)
		}
	case <-ctx.Done():
		waitErr := <-waitCh
		if err == nil && waitErr != nil {
			err = fmt.Errorf("ACP agent exited: %w", waitErr)
		}
		if err == nil {
			err = ctx.Err()
		}
	case <-time.After(2 * time.Second):
		cancel()
		waitErr := <-waitCh
		if err == nil && waitErr != nil {
			err = fmt.Errorf("ACP agent exited: %w", waitErr)
		}
	}
	return err
}

func finalizeACPOutput(ctx context.Context, w *workspace.Workspace, input *message.RunnerInput, response []byte, maxOutput int64, outputMode string) error {
	input.AddMetadata("agent.output", string(response))
	payload, written, err := w.ReadWrittenPayload()
	if err != nil {
		return fmt.Errorf("read updated ACP event payload: %w", err)
	}
	if written {
		input.SetData(payload)
	} else if outputMode != "explicit" {
		input.SetData(response)
	}
	if !w.HasSnapshot() {
		return nil
	}
	patch, patchHash, err := w.Patch(ctx, maxOutput)
	if err != nil {
		return err
	}
	ref := w.Ref()
	input.AddMetadata("agent.patch", string(patch))
	input.AddMetadata("agent.patch_sha256", patchHash)
	input.AddMetadata("agent.snapshot.repository", ref.RepositoryID)
	input.AddMetadata("agent.snapshot.commit", ref.Commit)
	return nil
}

func (r *ACPRunner) Close() error { return nil }

func acpEnvironment(parent []string, overrides map[string]string) ([]string, error) {
	allowed := map[string]bool{
		"HOME": true, "PATH": true, "USER": true, "LOGNAME": true,
		"TMPDIR": true, "TMP": true, "TEMP": true, "SHELL": true,
		"LANG": true, "LC_ALL": true, "LC_CTYPE": true,
		"XDG_CONFIG_HOME": true, "XDG_DATA_HOME": true, "XDG_CACHE_HOME": true,
		"APPDATA": true, "LOCALAPPDATA": true, "USERPROFILE": true, "SYSTEMROOT": true,
		"DOCKER_CONFIG": true, "DOCKER_CONTEXT": true,
	}
	values := make(map[string]string, len(allowed)+len(overrides))
	for _, entry := range parent {
		key, value, ok := strings.Cut(entry, "=")
		if ok && allowed[key] {
			values[key] = value
		}
	}
	for key, value := range overrides {
		if strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, '\x00') {
			return nil, fmt.Errorf("invalid ACP environment entry %q", key)
		}
		values[key] = value
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	env := make([]string, 0, len(keys))
	for _, key := range keys {
		env = append(env, key+"="+values[key])
	}
	return env, nil
}

func setSessionModel(ctx context.Context, conn *acp.ClientSideConnection, sessionID acp.SessionId, options []acp.SessionConfigOption, model string) error {
	var optionSummary []string
	for _, option := range options {
		if option.Select == nil || string(option.Select.Id) != "model" {
			if option.Select != nil {
				optionSummary = append(optionSummary, string(option.Select.Id))
			}
			continue
		}
		modelValue := findModelOption(option.Select.Options, model)
		if modelValue == "" {
			return fmt.Errorf("ACP adapter does not offer model %q (available model IDs and names: %s)", model, describeModelOptions(option.Select.Options))
		}
		response, err := conn.SetSessionConfigOption(ctx, acp.SetSessionConfigOptionRequest{
			ValueId: &acp.SetSessionConfigOptionValueId{
				ConfigId:  option.Select.Id,
				SessionId: sessionID,
				Value:     acp.SessionConfigValueId(modelValue),
			},
		})
		if err != nil {
			return fmt.Errorf("select ACP model %q: %w", model, err)
		}
		for _, updated := range response.ConfigOptions {
			if updated.Select != nil && updated.Select.Id == option.Select.Id && string(updated.Select.CurrentValue) == modelValue {
				return nil
			}
		}
		return fmt.Errorf("ACP adapter did not confirm selected model %q", model)
	}
	return fmt.Errorf("ACP adapter does not expose a model selection; cannot select %q (selectors: %s)", model, strings.Join(optionSummary, ", "))
}

func findModelOption(options acp.SessionConfigSelectOptions, model string) string {
	model = strings.TrimSpace(model)
	if options.Ungrouped != nil {
		for _, option := range *options.Ungrouped {
			if strings.EqualFold(string(option.Value), model) || strings.EqualFold(option.Name, model) {
				return string(option.Value)
			}
		}
	}
	if options.Grouped != nil {
		for _, group := range *options.Grouped {
			for _, option := range group.Options {
				if strings.EqualFold(string(option.Value), model) || strings.EqualFold(option.Name, model) {
					return string(option.Value)
				}
			}
		}
	}
	return ""
}

func describeModelOptions(options acp.SessionConfigSelectOptions) string {
	var models []string
	if options.Ungrouped != nil {
		for _, option := range *options.Ungrouped {
			models = append(models, fmt.Sprintf("%s (%s)", option.Value, option.Name))
		}
	}
	if options.Grouped != nil {
		for _, group := range *options.Grouped {
			for _, option := range group.Options {
				models = append(models, fmt.Sprintf("%s (%s)", option.Value, option.Name))
			}
		}
	}
	sort.Strings(models)
	return strings.Join(models, ", ")
}

func (r *ACPRunner) RequiresWorkspace() bool { return true }

type fileClient struct {
	outputMu sync.Mutex
	output   limitedBuffer
}

func (c *fileClient) CompleteElicitation(context.Context, acp.CompleteElicitationNotification) error {
	return errors.New("ACP elicitation is disabled")
}

func (c *fileClient) CreateElicitation(context.Context, acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	return acp.CreateElicitationResponse{}, errors.New("ACP elicitation is disabled")
}

func (c *fileClient) ReadTextFile(context.Context, acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	return acp.ReadTextFileResponse{}, errors.New("ACP filesystem callbacks are disabled; use event-artifacts MCP tools")
}

func (c *fileClient) WriteTextFile(context.Context, acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	return acp.WriteTextFileResponse{}, errors.New("ACP filesystem callbacks are disabled; use event-artifacts MCP tools")
}

func (c *fileClient) RequestPermission(_ context.Context, _ acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	return acp.RequestPermissionResponse{Outcome: acp.NewRequestPermissionOutcomeCancelled()}, nil
}

func (c *fileClient) SessionUpdate(_ context.Context, req acp.SessionNotification) error {
	chunk := req.Update.AgentMessageChunk
	if chunk == nil || chunk.Content.Text == nil {
		return nil
	}
	c.outputMu.Lock()
	defer c.outputMu.Unlock()
	_, err := c.output.Write([]byte(chunk.Content.Text.Text))
	return err
}

func (c *fileClient) CreateTerminal(context.Context, acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	return acp.CreateTerminalResponse{}, errors.New("ACP terminal access is disabled")
}
func (c *fileClient) KillTerminal(context.Context, acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	return acp.KillTerminalResponse{}, errors.New("ACP terminal access is disabled")
}
func (c *fileClient) TerminalOutput(context.Context, acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	return acp.TerminalOutputResponse{}, errors.New("ACP terminal access is disabled")
}
func (c *fileClient) ReleaseTerminal(context.Context, acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	return acp.ReleaseTerminalResponse{}, errors.New("ACP terminal access is disabled")
}
func (c *fileClient) WaitForTerminalExit(context.Context, acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	return acp.WaitForTerminalExitResponse{}, errors.New("ACP terminal access is disabled")
}

type limitedBuffer struct {
	bytes []byte
	limit int64
	err   error
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if int64(len(b.bytes))+int64(len(p)) > b.limit {
		b.err = fmt.Errorf("ACP response exceeds %d bytes", b.limit)
		return 0, b.err
	}
	b.bytes = append(b.bytes, p...)
	return len(p), nil
}

func (b *limitedBuffer) Bytes() []byte { return b.bytes }

func (b *limitedBuffer) Err() error { return b.err }

var _ connectors.Runner = (*ACPRunner)(nil)
var _ acp.Client = (*fileClient)(nil)

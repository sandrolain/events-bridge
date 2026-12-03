// Package main provides an ADK-backed agent runner.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/workspace"
	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/agent/llmagent"
	"google.golang.org/adk/v2/model/openaimodel"
	"google.golang.org/adk/v2/runner"
	"google.golang.org/adk/v2/session"
	"google.golang.org/adk/v2/tool"
	"google.golang.org/adk/v2/tool/functiontool"
	"google.golang.org/genai"
)

const agentName = "events_bridge_agent"
const eventPayloadEncoding = "base64"

type RunnerConfig struct {
	Model          string        `mapstructure:"model" validate:"required"`
	APIKey         string        `mapstructure:"apiKey"` //nolint:gosec // secret reference supplied by deployment config
	APIURL         string        `mapstructure:"apiUrl"`
	API            string        `mapstructure:"api" validate:"omitempty,oneof=responses chat_completions"`
	Instruction    string        `mapstructure:"instruction" validate:"required"`
	Timeout        time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
	MaxOutputBytes int64         `mapstructure:"maxOutputBytes" default:"1048576" validate:"gt=0"`
	MaxPatchBytes  int64         `mapstructure:"maxPatchBytes" default:"1048576" validate:"gt=0"`
	OutputMode     string        `mapstructure:"outputMode" validate:"omitempty,oneof=legacy explicit"`
}

type ADKRunner struct {
	cfg *RunnerConfig
}

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if strings.TrimSpace(cfg.Model) == "" || strings.TrimSpace(cfg.Instruction) == "" {
		return nil, errors.New("ADK model and instruction are required")
	}
	if cfg.OutputMode != "" && cfg.OutputMode != "legacy" && cfg.OutputMode != "explicit" {
		return nil, fmt.Errorf("unsupported ADK output mode %q; expected legacy or explicit", cfg.OutputMode)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Minute
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = 1 << 20
	}
	if cfg.MaxPatchBytes <= 0 {
		cfg.MaxPatchBytes = 1 << 20
	}
	if cfg.API != "" && cfg.API != string(openaimodel.APIResponses) && cfg.API != string(openaimodel.APIChatCompletions) {
		return nil, fmt.Errorf("unsupported OpenAI API %q", cfg.API)
	}
	return &ADKRunner{cfg: cfg}, nil
}

func (r *ADKRunner) RequiresWorkspace() bool { return true }

func (r *ADKRunner) Process(parent context.Context, input *message.RunnerInput) error {
	if err := parent.Err(); err != nil {
		return err
	}
	w := input.GetWorkspace()
	if w == nil {
		return errors.New("ADK runner requires an attached workspace")
	}
	ctx, cancel := context.WithTimeout(parent, r.cfg.Timeout)
	defer cancel()

	apiKey, err := secrets.Resolve(r.cfg.APIKey)
	if err != nil {
		return fmt.Errorf("resolve ADK apiKey: %w", err)
	}
	model, err := openaimodel.NewModel(ctx, r.cfg.Model, &openaimodel.ClientConfig{
		APIKey:  apiKey,
		BaseURL: r.cfg.APIURL,
		API:     openaimodel.API(r.cfg.API),
	})
	if err != nil {
		return fmt.Errorf("create ADK model: %w", err)
	}
	tools, err := workspaceTools(w)
	if err != nil {
		return err
	}
	root, err := llmagent.New(llmagent.Config{
		Name:        agentName,
		Description: "Processes one event using policy-checked workspace file tools.",
		Instruction: r.cfg.Instruction + "\nAccess snapshot files only with read_file and write_file. Use read_event_payload and write_event_payload to read or replace the current pipeline payload as lossless base64. Use read_event_data only when the immutable original source bytes are needed. Do not use shell, terminal, or other filesystem mechanisms.",
		Model:       model,
		Tools:       tools,
	})
	if err != nil {
		return fmt.Errorf("create ADK agent: %w", err)
	}
	agentRunner, err := runner.New(runner.Config{
		AppName:           "events-bridge",
		Agent:             root,
		SessionService:    session.InMemoryService(),
		AutoCreateSession: true,
	})
	if err != nil {
		return fmt.Errorf("create ADK runner: %w", err)
	}
	data, err := input.GetData()
	if err != nil {
		return fmt.Errorf("read event data: %w", err)
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		return fmt.Errorf("read event metadata: %w", err)
	}
	eventInput := struct {
		Data                 string            `json:"data,omitempty"`
		EventDataArtifact    string            `json:"eventDataArtifact"`
		SourceDataPresent    bool              `json:"sourceDataPresent"`
		EventPayloadArtifact string            `json:"eventPayloadArtifact"`
		PayloadPresent       bool              `json:"payloadPresent"`
		Metadata             map[string]string `json:"metadata"`
	}{EventDataArtifact: w.EventDataURI(), SourceDataPresent: w.HasEventData(), EventPayloadArtifact: w.EventPayloadURI(), PayloadPresent: w.HasPayload(), Metadata: metadata}
	if utf8.Valid(data) {
		eventInput.Data = string(data)
	}
	payload, err := json.Marshal(eventInput)
	if err != nil {
		return fmt.Errorf("encode event input: %w", err)
	}

	var output strings.Builder
	for event, runErr := range agentRunner.Run(ctx, "events-bridge", "", genai.NewContentFromText(string(payload), genai.RoleUser), agent.RunConfig{}) {
		if runErr != nil {
			return fmt.Errorf("run ADK agent: %w", runErr)
		}
		if event == nil || event.Author != agentName || event.Content == nil {
			continue
		}
		for _, part := range event.Content.Parts {
			if part != nil && !part.Thought && part.Text != "" {
				output.WriteString(part.Text)
			}
		}
		if int64(output.Len()) > r.cfg.MaxOutputBytes {
			return fmt.Errorf("ADK output exceeds %d bytes", r.cfg.MaxOutputBytes)
		}
	}
	if output.Len() == 0 {
		return errors.New("ADK agent returned no text output")
	}
	return finalizeADKOutput(ctx, w, input, []byte(output.String()), r.cfg.MaxPatchBytes, r.cfg.OutputMode)
}

func finalizeADKOutput(ctx context.Context, w *workspace.Workspace, input *message.RunnerInput, response []byte, maxPatchBytes int64, outputMode string) error {
	input.AddMetadata("agent.output", string(response))
	if w.PayloadModified() {
		payload, err := w.ReadPayload(w.EventPayloadURI())
		if err != nil {
			return fmt.Errorf("read updated ADK event payload: %w", err)
		}
		input.SetData(payload)
	} else if outputMode != "explicit" {
		input.SetData(response)
	}
	if !w.HasSnapshot() {
		return nil
	}
	patch, patchHash, err := w.Patch(ctx, maxPatchBytes)
	if err != nil {
		return fmt.Errorf("collect ADK workspace patch: %w", err)
	}
	ref := w.Ref()
	input.AddMetadata("agent.patch", string(patch))
	input.AddMetadata("agent.patch_sha256", patchHash)
	input.AddMetadata("agent.snapshot.repository", ref.RepositoryID)
	input.AddMetadata("agent.snapshot.commit", ref.Commit)
	return nil
}

func (r *ADKRunner) Close() error { return nil }

type readFileArgs struct {
	Path string `json:"path"`
}

type readFileResult struct {
	Content string `json:"content"`
}

type writeFileArgs struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

type writeFileResult struct {
	Written bool `json:"written"`
}

type readEventDataArgs struct {
	URI string `json:"uri" jsonschema:"event-data:// URI of the original event payload"`
}

type readEventDataResult struct {
	URI      string `json:"uri"`
	Encoding string `json:"encoding"`
	Data     string `json:"data" jsonschema:"base64-encoded exact event payload bytes"`
}

type readEventPayloadArgs struct {
	URI string `json:"uri" jsonschema:"event-payload:// URI of the mutable pipeline payload"`
}

type readEventPayloadResult struct {
	URI      string `json:"uri"`
	Encoding string `json:"encoding"`
	Data     string `json:"data" jsonschema:"base64-encoded current pipeline payload bytes"`
}

type writeEventPayloadArgs struct {
	URI      string `json:"uri" jsonschema:"event-payload:// URI of the mutable pipeline payload"`
	Encoding string `json:"encoding" jsonschema:"base64"`
	Data     string `json:"data" jsonschema:"base64-encoded replacement payload bytes"`
}

func workspaceTools(w *workspace.Workspace) ([]tool.Tool, error) {
	readTool, err := functiontool.New(functiontool.Config{
		Name:        "read_file",
		Description: "Read a UTF-8 text file from the attempt workspace. Paths are relative to its root.",
	}, func(_ agent.Context, args readFileArgs) (readFileResult, error) {
		return readWorkspaceFile(w, args)
	})
	if err != nil {
		return nil, fmt.Errorf("create ADK read_file tool: %w", err)
	}
	writeTool, err := functiontool.New(functiontool.Config{
		Name:        "write_file",
		Description: "Create or replace a UTF-8 text file in the attempt workspace. Paths are relative to its root.",
	}, func(_ agent.Context, args writeFileArgs) (writeFileResult, error) {
		return writeWorkspaceFile(w, args)
	})
	if err != nil {
		return nil, fmt.Errorf("create ADK write_file tool: %w", err)
	}
	readEventDataTool, err := functiontool.New(functiontool.Config{
		Name:        "read_event_data",
		Description: "Read the original event payload losslessly as base64-encoded bytes; this read-only artifact is separate from snapshot files.",
	}, func(_ agent.Context, args readEventDataArgs) (readEventDataResult, error) {
		return readWorkspaceEventData(w, args)
	})
	if err != nil {
		return nil, fmt.Errorf("create ADK read_event_data tool: %w", err)
	}
	readPayloadTool, err := functiontool.New(functiontool.Config{
		Name:        "read_event_payload",
		Description: "Read the current mutable pipeline payload losslessly as base64-encoded bytes.",
	}, func(_ agent.Context, args readEventPayloadArgs) (readEventPayloadResult, error) {
		return readWorkspacePayload(w, args)
	})
	if err != nil {
		return nil, fmt.Errorf("create ADK read_event_payload tool: %w", err)
	}
	writePayloadTool, err := functiontool.New(functiontool.Config{
		Name:        "write_event_payload",
		Description: "Replace the current pipeline payload with base64-encoded bytes; the result becomes data for subsequent runners.",
	}, func(_ agent.Context, args writeEventPayloadArgs) (writeFileResult, error) {
		return writeWorkspacePayload(w, args)
	})
	if err != nil {
		return nil, fmt.Errorf("create ADK write_event_payload tool: %w", err)
	}
	return []tool.Tool{readTool, writeTool, readEventDataTool, readPayloadTool, writePayloadTool}, nil
}

func readWorkspaceEventData(w *workspace.Workspace, args readEventDataArgs) (readEventDataResult, error) {
	data, err := w.ReadEventData(args.URI)
	if err != nil {
		return readEventDataResult{}, err
	}
	return readEventDataResult{
		URI:      args.URI,
		Encoding: eventPayloadEncoding,
		Data:     base64.StdEncoding.EncodeToString(data),
	}, nil
}

func readWorkspacePayload(w *workspace.Workspace, args readEventPayloadArgs) (readEventPayloadResult, error) {
	data, err := w.ReadPayload(args.URI)
	if err != nil {
		return readEventPayloadResult{}, err
	}
	return readEventPayloadResult{URI: args.URI, Encoding: eventPayloadEncoding, Data: base64.StdEncoding.EncodeToString(data)}, nil
}

func writeWorkspacePayload(w *workspace.Workspace, args writeEventPayloadArgs) (writeFileResult, error) {
	if args.Encoding != eventPayloadEncoding {
		return writeFileResult{}, fmt.Errorf("unsupported event payload encoding %q; expected base64", args.Encoding)
	}
	if err := w.WritePayloadBase64(args.URI, args.Data); err != nil {
		return writeFileResult{}, err
	}
	return writeFileResult{Written: true}, nil
}

func readWorkspaceFile(w *workspace.Workspace, args readFileArgs) (readFileResult, error) {
	data, err := w.ReadFile(args.Path)
	if err != nil {
		return readFileResult{}, err
	}
	return readFileResult{Content: string(data)}, nil
}

func writeWorkspaceFile(w *workspace.Workspace, args writeFileArgs) (writeFileResult, error) {
	if err := w.WriteFile(args.Path, []byte(args.Content)); err != nil {
		return writeFileResult{}, err
	}
	return writeFileResult{Written: true}, nil
}

// Package main provides an ADK-backed agent runner.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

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

type RunnerConfig struct {
	Model          string        `mapstructure:"model" validate:"required"`
	APIKey         string        `mapstructure:"apiKey"` //nolint:gosec // secret reference supplied by deployment config
	APIURL         string        `mapstructure:"apiUrl"`
	API            string        `mapstructure:"api" validate:"omitempty,oneof=responses chat_completions"`
	Instruction    string        `mapstructure:"instruction" validate:"required"`
	Timeout        time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
	MaxOutputBytes int64         `mapstructure:"maxOutputBytes" default:"1048576" validate:"gt=0"`
	MaxPatchBytes  int64         `mapstructure:"maxPatchBytes" default:"1048576" validate:"gt=0"`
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
		Instruction: r.cfg.Instruction + "\nAccess files only with the provided read_file and write_file tools. Do not use shell, terminal, or other filesystem mechanisms.",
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
	payload, err := json.Marshal(struct {
		Data     string            `json:"data"`
		Metadata map[string]string `json:"metadata"`
	}{Data: string(data), Metadata: metadata})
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
	patch, patchHash, err := w.Patch(ctx, r.cfg.MaxPatchBytes)
	if err != nil {
		return fmt.Errorf("collect ADK workspace patch: %w", err)
	}
	ref := w.Ref()
	input.SetData([]byte(output.String()))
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
	return []tool.Tool{readTool, writeTool}, nil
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

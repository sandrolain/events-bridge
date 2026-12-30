package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/sandrolain/events-bridge/src/common/encdec"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	openai "github.com/sashabaranov/go-openai"
)

// Ensure GPTRunner implements connectors.Runner
var _ connectors.Runner = &GPTRunner{}

const (
	errNoChoicesFromOpenAI = "no choices from openai"
)

type RunnerConfig struct {
	ApiURL    string        `mapstructure:"apiUrl" validate:"required"`
	ApiKey    string        `mapstructure:"apiKey" validate:"required"` //nolint:gosec // user-configured API key field
	Prompt    string        `mapstructure:"prompt" validate:"required"`
	Model     string        `mapstructure:"model" validate:"required"`
	MaxTokens int           `mapstructure:"maxTokens"`
	Timeout   time.Duration `mapstructure:"timeout" default:"10s" validate:"required"`
	// TLS configuration for connecting to custom/OpenAI-compatible endpoints
	TLS *tlsconfig.Config `mapstructure:"tls"`
	// Number of retries on transient API failures (429/5xx). Defaults to 2.
	Retries int `mapstructure:"retries" default:"2"`
	// Initial backoff between retries
	RetryBackoff time.Duration `mapstructure:"retryBackoff" default:"250ms"`
	// Whether to log full prompts (may contain sensitive data). Defaults to false.
	LogPrompt bool `mapstructure:"logPrompt" default:"false"`
}

type GPTRunner struct {
	cfg     *RunnerConfig
	slog    *slog.Logger
	client  *openai.Client
	decoder encdec.MessageDecoder
}

func NewRunnerConfig() any {
	return new(RunnerConfig)
}

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	decoder, err := encdec.NewMessageDecoder("json", "metadata", "data")
	if err != nil {
		return nil, fmt.Errorf("failed to create message decoder: %w", err)
	}

	// Resolve API key: support raw, env:VAR, file:/path
	apiKey, err := secrets.Resolve(cfg.ApiKey)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve apiKey: %w", err)
	}

	clientConfig := openai.DefaultConfig(apiKey)
	clientConfig.BaseURL = cfg.ApiURL
	// Use a hardened HTTP client with timeouts and optional TLS
	httpClient, err := buildHTTPClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to build http client: %w", err)
	}
	clientConfig.HTTPClient = httpClient

	client := openai.NewClientWithConfig(clientConfig)
	return &GPTRunner{
		cfg:     cfg,
		slog:    slog.Default().With("context", "GPT Runner"),
		client:  client,
		decoder: decoder,
	}, nil
}

func (g *GPTRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(parent)
	if err := parent.Err(); err != nil {
		return err
	}

	if g.cfg.LogPrompt {
		logger.Debug("sending prompt to openai", "prompt", g.cfg.Prompt)
	} else {
		logger.Debug("sending prompt to openai", "promptLen", len(g.cfg.Prompt))
	}

	// Credential metadata stays out of the prompt sent to the model.
	meta, err := message.MetadataWithoutCredentials(msg)
	if err != nil {
		return fmt.Errorf("failed to get message metadata: %w", err)
	}
	data, err := msg.GetData()
	if err != nil {
		return fmt.Errorf("failed to get message data: %w", err)
	}
	jsonData, err := g.decoder.EncodeMessage(encdec.NewEncDecMessage(meta, data))
	if err != nil {
		return fmt.Errorf("failed to encode message to json: %w", err)
	}

	ctx, cancel := context.WithTimeout(parent, g.cfg.Timeout)
	defer cancel()
	req := openai.ChatCompletionRequest{
		Model: g.cfg.Model,
		Messages: []openai.ChatCompletionMessage{{
			Role: openai.ChatMessageRoleUser,
			MultiContent: []openai.ChatMessagePart{
				{Type: openai.ChatMessagePartTypeText, Text: g.cfg.Prompt},
				{Type: openai.ChatMessagePartTypeText, Text: string(jsonData)},
			},
		}},
		MaxCompletionTokens: g.cfg.MaxTokens,
	}

	resp, err := g.createChatWithRetry(ctx, req)
	if err != nil {
		return fmt.Errorf("openai error: %w", err)
	}

	logger.Debug("openai response received", "choices", len(resp.Choices))
	if len(resp.Choices) == 0 {
		return errors.New(errNoChoicesFromOpenAI)
	}

	result := resp.Choices[0].Message.Content
	if g.cfg.LogPrompt {
		logger.Debug("openai response content", "content", result)
	} else {
		logger.Debug("openai response received", "contentLen", len(result))
	}

	// Add GPT result keys only; metadata set by earlier runners is kept as it is.
	if len(g.cfg.Model) > 0 {
		msg.AddMetadata("gpt_model", g.cfg.Model)
	}
	if len(resp.Choices) > 0 {
		// FinishReason may be empty depending on provider
		if fr := resp.Choices[0].FinishReason; string(fr) != "" {
			msg.AddMetadata("gpt_finish_reason", string(fr))
		}
	}
	if resp.Created > 0 {
		msg.AddMetadata("gpt_created", fmt.Sprintf("%d", resp.Created))
	}

	msg.SetData([]byte(result))

	return nil
}

func (g *GPTRunner) Close() error {
	return nil
}

// buildHTTPClient builds a hardened HTTP client with optional TLS configuration
func buildHTTPClient(cfg *RunnerConfig) (*http.Client, error) {
	// Build TLS config if requested
	var tlsConf *tls.Config
	if cfg.TLS != nil && cfg.TLS.Enabled {
		built, err := cfg.TLS.BuildClientConfig()
		if err != nil {
			return nil, err
		}
		tlsConf = built
	}

	transport := &http.Transport{
		TLSClientConfig:       tlsConf,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	// Overall timeout uses cfg.Timeout, add small buffer for network overhead
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   timeout + 2*time.Second,
	}
	return client, nil
}

// createChatWithRetry executes CreateChatCompletion with basic retry/backoff on transient errors
func (g *GPTRunner) createChatWithRetry(ctx context.Context, req openai.ChatCompletionRequest) (openai.ChatCompletionResponse, error) {
	retries := g.cfg.Retries
	if retries < 0 {
		retries = 0
	}
	backoff := g.cfg.RetryBackoff
	if backoff <= 0 {
		backoff = 250 * time.Millisecond
	}
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		resp, err := g.client.CreateChatCompletion(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !shouldRetry(err) || attempt == retries {
			break
		}
		// Sleep with linear backoff; keep simple to avoid extra deps
		select {
		case <-time.After(time.Duration(attempt+1) * backoff):
		case <-ctx.Done():
			return openai.ChatCompletionResponse{}, ctx.Err()
		}
	}
	return openai.ChatCompletionResponse{}, lastErr
}

func shouldRetry(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *openai.APIError
	if errors.As(err, &apiErr) {
		if apiErr.HTTPStatusCode == 429 || apiErr.HTTPStatusCode >= 500 {
			return true
		}
		return false
	}
	// Network-level transient errors could be retried but we keep conservative defaults
	return false
}

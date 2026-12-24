package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ connectors.Runner = (*TelegramRunner)(nil)

const (
	maxTextRunes    = 4096
	maxCaptionRunes = 1024

	// Bounds for what an unexpected server reply can put in memory and in error texts.
	maxResponseBytes = 1 << 20
	maxErrorRunes    = 500
)

// refusedStatus is a reply that would be the same on every attempt.
type refusedStatus int

func (s refusedStatus) Error() string {
	return fmt.Sprintf("request refused with HTTP status %d", int(s))
}

type apiClient struct{ client *http.Client }

func (c apiClient) Do(req *http.Request) (*http.Response, error) {
	// #nosec G704 -- the URL comes from the validated apiUrl option, never from event data
	resp, err := c.client.Do(req) //nolint:gosec
	if err != nil {
		return nil, err
	}
	if (resp.StatusCode >= 300 && resp.StatusCode < 400) || resp.StatusCode == http.StatusRequestEntityTooLarge {
		if err := resp.Body.Close(); err != nil {
			slog.Warn("failed to close Telegram response", "error", err)
		}
		return nil, refusedStatus(resp.StatusCode)
	}
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.LimitReader(resp.Body, maxResponseBytes), resp.Body}
	return resp, nil
}

// The token becomes part of the request path, so only its documented form is accepted.
var tokenPattern = regexp.MustCompile(`^[0-9]+:[A-Za-z0-9_-]+$`)

// RunnerConfig configures the Telegram runner.
type RunnerConfig struct {
	Token  string `mapstructure:"token" validate:"required"` //nolint:gosec // user-configured credential field
	ChatID string `mapstructure:"chatId"`
	// ChatIDFromMetadataKey overrides ChatID when the metadata key has a value.
	ChatIDFromMetadataKey string `mapstructure:"chatIdFromMetadataKey"`
	// AllowedChatIDs lists the chats accepted from metadata.
	AllowedChatIDs []string `mapstructure:"allowedChatIds"`
	ParseMode      string   `mapstructure:"parseMode" validate:"omitempty,oneof=HTML MarkdownV2"`
	// DocumentPath sends this workspace file, using the payload as its caption.
	DocumentPath string        `mapstructure:"documentPath"`
	APIURL       string        `mapstructure:"apiUrl" default:"https://api.telegram.org"`
	Timeout      time.Duration `mapstructure:"timeout" default:"15s" validate:"gt=0"`
}

// NewRunnerConfig returns the configuration with its defaults.
func NewRunnerConfig() any {
	return &RunnerConfig{APIURL: "https://api.telegram.org", Timeout: 15 * time.Second}
}

// TelegramRunner sends the message payload to a Telegram chat.
type TelegramRunner struct {
	cfg   RunnerConfig
	token string
	bot   *bot.Bot
}

// NewRunner validates the configuration. It does not call Telegram.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	input, ok := anyCfg.(*RunnerConfig)
	if !ok || input == nil {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	cfg := *input
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	token, err := secrets.Resolve(cfg.Token)
	if err != nil {
		return nil, fmt.Errorf("resolve token: %w", err)
	}
	if !tokenPattern.MatchString(token) {
		return nil, errors.New("token is empty or malformed")
	}
	client := &http.Client{
		Timeout: cfg.Timeout,
		// A redirect would repeat the message, and the token, to another address.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	telegram, err := bot.New(token, bot.WithSkipGetMe(), bot.WithServerURL(strings.TrimSuffix(cfg.APIURL, "/")),
		bot.WithHTTPClient(cfg.Timeout, apiClient{client}))
	if err != nil {
		return nil, fmt.Errorf("create Telegram client: %w", err)
	}
	return &TelegramRunner{cfg: cfg, token: token, bot: telegram}, nil
}

func (c *RunnerConfig) validate() error {
	if c.APIURL == "" {
		c.APIURL = "https://api.telegram.org"
	}
	if c.Timeout <= 0 {
		c.Timeout = 15 * time.Second
	}
	if c.ChatID == "" && c.ChatIDFromMetadataKey == "" {
		return errors.New("chatId or chatIdFromMetadataKey is required")
	}
	if c.ChatIDFromMetadataKey != "" && len(c.AllowedChatIDs) == 0 {
		return errors.New("chatIdFromMetadataKey requires allowedChatIds")
	}
	if c.ParseMode != "" && c.ParseMode != "HTML" && c.ParseMode != "MarkdownV2" {
		return errors.New("parseMode must be HTML or MarkdownV2")
	}
	address, err := url.Parse(c.APIURL)
	if err != nil || address.Host == "" {
		return errors.New("invalid apiUrl")
	}
	ip := net.ParseIP(address.Hostname())
	loopback := address.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())
	if address.Scheme != "https" && (address.Scheme != "http" || !loopback) {
		return errors.New("apiUrl must use https unless the host is loopback")
	}
	return nil
}

// RequiresWorkspace reports whether a document has to be read.
func (r *TelegramRunner) RequiresWorkspace() bool { return r.cfg.DocumentPath != "" }

// RequiresNeutralWorkspace keeps the workspace content unchanged.
func (r *TelegramRunner) RequiresNeutralWorkspace() bool { return r.RequiresWorkspace() }

// Process sends one message. The payload and metadata are not modified.
func (r *TelegramRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	metadata, data, err := msg.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("get metadata and data: %w", err)
	}

	chatID := r.cfg.ChatID
	if value := metadata[r.cfg.ChatIDFromMetadataKey]; r.cfg.ChatIDFromMetadataKey != "" && value != "" {
		if !slices.Contains(r.cfg.AllowedChatIDs, value) {
			return message.Permanent(errors.New("chat in metadata is not allowed"))
		}
		chatID = value
	}
	if chatID == "" {
		return message.Permanent(errors.New("message has no chat"))
	}

	limit := maxTextRunes
	if r.cfg.DocumentPath != "" {
		limit = maxCaptionRunes
	} else if len(data) == 0 {
		return message.Permanent(errors.New("message text is empty"))
	}
	// With a parse mode Telegram counts the text after removing markup, so it decides.
	if r.cfg.ParseMode == "" && utf8.RuneCount(data) > limit {
		return message.Permanent(fmt.Errorf("message text exceeds %d characters", limit))
	}

	ctx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()

	if r.cfg.DocumentPath == "" {
		_, err = r.bot.SendMessage(ctx, &bot.SendMessageParams{
			ChatID: chatID, Text: string(data), ParseMode: models.ParseMode(r.cfg.ParseMode),
		})
		return r.classify(err)
	}

	w := msg.GetWorkspace()
	if w == nil {
		return errors.New("telegram document requires a workspace")
	}
	content, err := w.ReadFile(r.cfg.DocumentPath)
	if err != nil {
		// The same workspace fails the same way on every attempt.
		return message.Permanent(fmt.Errorf("read document %q: %w", r.cfg.DocumentPath, err))
	}
	_, err = r.bot.SendDocument(ctx, &bot.SendDocumentParams{
		ChatID:    chatID,
		Document:  &models.InputFileUpload{Filename: path.Base(r.cfg.DocumentPath), Data: bytes.NewReader(content)},
		Caption:   string(data),
		ParseMode: models.ParseMode(r.cfg.ParseMode),
	})
	return r.classify(err)
}

// classify marks refused requests as permanent and removes the token from the error text.
func (r *TelegramRunner) classify(err error) error {
	if err == nil {
		return nil
	}
	var migrate *bot.MigrateError
	var refused refusedStatus
	permanent := errors.As(err, &migrate) || errors.As(err, &refused) ||
		errors.Is(err, bot.ErrorBadRequest) || errors.Is(err, bot.ErrorUnauthorized) ||
		errors.Is(err, bot.ErrorForbidden) || errors.Is(err, bot.ErrorNotFound)
	if text := r.sanitize(err.Error()); text != err.Error() {
		err = errors.New(text)
	}
	err = fmt.Errorf("send to Telegram: %w", err)
	if permanent {
		return message.Permanent(err)
	}
	return err
}

// sanitize removes the token, also when a server echoed it URL-encoded, and truncates long texts.
func (r *TelegramRunner) sanitize(text string) string {
	// The part after the colon is the secret and is never changed by URL encoding.
	_, secret, _ := strings.Cut(r.token, ":")
	text = strings.ReplaceAll(strings.ReplaceAll(text, r.token, "***"), secret, "***")
	if runes := []rune(text); len(runes) > maxErrorRunes {
		text = string(runes[:maxErrorRunes]) + "..."
	}
	return text
}

// Close has nothing to release.
func (r *TelegramRunner) Close() error { return nil }

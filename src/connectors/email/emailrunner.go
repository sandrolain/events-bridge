package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	netmail "net/mail"
	"net/textproto"
	"path"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/wneessen/go-mail"
)

var _ connectors.Runner = (*EmailRunner)(nil)

const (
	tlsModeStartTLS = "starttls"
	tlsModeTLS      = "tls"
	tlsModeNone     = "none"
)

// RunnerConfig configures the email runner.
type RunnerConfig struct {
	Host     string           `mapstructure:"host" validate:"required"`
	Port     int              `mapstructure:"port" validate:"min=0,max=65535"`
	TLSMode  string           `mapstructure:"tlsMode" default:"starttls" validate:"omitempty,oneof=starttls tls none"`
	TLS      tlsconfig.Config `mapstructure:"tls"`
	Username string           `mapstructure:"username"`
	Password string           `mapstructure:"password"` //nolint:gosec // user-configured credential field
	From     string           `mapstructure:"from" validate:"required"`
	To       []string         `mapstructure:"to"`
	Cc       []string         `mapstructure:"cc"`
	Bcc      []string         `mapstructure:"bcc"`
	Subject  string           `mapstructure:"subject"`
	// SubjectFromMetadataKey overrides Subject when the metadata key has a value.
	SubjectFromMetadataKey string `mapstructure:"subjectFromMetadataKey"`
	// ToFromMetadataKey overrides To with a comma-separated address list from metadata.
	ToFromMetadataKey string `mapstructure:"toFromMetadataKey"`
	// AllowedRecipients lists the addresses or "@domain" entries accepted from metadata.
	AllowedRecipients []string      `mapstructure:"allowedRecipients"`
	ContentType       string        `mapstructure:"contentType" default:"text/plain" validate:"omitempty,oneof=text/plain text/html"`
	Attachments       []string      `mapstructure:"attachments"`
	Timeout           time.Duration `mapstructure:"timeout" default:"15s" validate:"gt=0"`
}

// NewRunnerConfig returns the configuration with its defaults.
func NewRunnerConfig() any {
	return &RunnerConfig{TLSMode: tlsModeStartTLS, ContentType: "text/plain", Timeout: 15 * time.Second}
}

// EmailRunner sends the message payload as the body of an email.
type EmailRunner struct {
	cfg    RunnerConfig
	client *mail.Client
}

// NewRunner validates the configuration. It does not connect to the server.
func NewRunner(anyCfg any) (connectors.Runner, error) {
	input, ok := anyCfg.(*RunnerConfig)
	if !ok || input == nil {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	cfg := *input
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	options, err := cfg.clientOptions()
	if err != nil {
		return nil, err
	}
	client, err := mail.NewClient(cfg.Host, options...)
	if err != nil {
		return nil, fmt.Errorf("create SMTP client: %w", err)
	}
	return &EmailRunner{cfg: cfg, client: client}, nil
}

func (c *RunnerConfig) validate() error {
	if c.TLSMode == "" {
		c.TLSMode = tlsModeStartTLS
	}
	if c.ContentType == "" {
		c.ContentType = "text/plain"
	}
	if c.Timeout <= 0 {
		c.Timeout = 15 * time.Second
	}
	if c.TLSMode == tlsModeNone && (c.Username != "" || c.Password != "") {
		return errors.New("tlsMode none cannot be used with credentials")
	}
	if (c.Username == "") != (c.Password == "") {
		return errors.New("username and password must be set together")
	}
	if len(c.To)+len(c.Cc)+len(c.Bcc) == 0 && c.ToFromMetadataKey == "" {
		return errors.New("at least one of to, cc, bcc or toFromMetadataKey is required")
	}
	if c.ToFromMetadataKey != "" && len(c.AllowedRecipients) == 0 {
		return errors.New("toFromMetadataKey requires allowedRecipients")
	}
	for _, address := range slices.Concat([]string{c.From}, c.To, c.Cc, c.Bcc) {
		if _, err := netmail.ParseAddress(address); err != nil {
			return fmt.Errorf("invalid address %q: %w", address, err)
		}
	}
	if hasControl(c.Subject) {
		return errors.New("subject contains control characters")
	}
	return nil
}

func (c *RunnerConfig) clientOptions() ([]mail.Option, error) {
	port := c.Port
	options := []mail.Option{mail.WithTimeout(c.Timeout)}
	switch c.TLSMode {
	case tlsModeStartTLS:
		if port == 0 {
			port = 587
		}
		options = append(options, mail.WithTLSPolicy(mail.TLSMandatory))
	case tlsModeTLS:
		if port == 0 {
			port = 465
		}
		options = append(options, mail.WithSSL())
	case tlsModeNone:
		if port == 0 {
			port = 25
		}
		options = append(options, mail.WithTLSPolicy(mail.NoTLS))
	default:
		return nil, fmt.Errorf("unknown tlsMode %q", c.TLSMode)
	}
	options = append(options, mail.WithPort(port))

	tlsCfg, err := tlsconfig.BuildClientConfigIfEnabled(&c.TLS)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		if tlsCfg.ServerName == "" {
			tlsCfg.ServerName = c.Host
		}
		options = append(options, mail.WithTLSConfig(tlsCfg))
	}

	if c.Username != "" {
		password, err := secrets.Resolve(c.Password)
		if err != nil {
			return nil, fmt.Errorf("resolve password: %w", err)
		}
		if password == "" {
			return nil, errors.New("password resolves to an empty value")
		}
		options = append(options, mail.WithSMTPAuth(mail.SMTPAuthAutoDiscover),
			mail.WithUsername(c.Username), mail.WithPassword(password))
	}
	return options, nil
}

// RequiresWorkspace reports whether attachments have to be read.
func (r *EmailRunner) RequiresWorkspace() bool { return len(r.cfg.Attachments) > 0 }

// RequiresNeutralWorkspace keeps the workspace content unchanged.
func (r *EmailRunner) RequiresNeutralWorkspace() bool { return r.RequiresWorkspace() }

// Process sends one email. The payload and metadata are not modified.
func (r *EmailRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	email, err := r.compose(msg)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()

	client, err := r.client.DialToSMTPClientWithContext(ctx)
	if err != nil {
		return classify(fmt.Errorf("connect to SMTP server: %w", err))
	}
	defer func() {
		// A failed QUIT after delivery must not cause the message to be sent again.
		if closeErr := r.client.CloseWithSMTPClient(client); closeErr != nil {
			connectors.LoggerFromContext(ctx).Warn("failed to close SMTP connection", "error", closeErr)
		}
	}()

	if err := r.client.SendWithSMTPClient(client, email); err != nil {
		if email.IsDelivered() {
			connectors.LoggerFromContext(ctx).Warn("SMTP error after delivery", "error", err)
			return nil
		}
		return classify(fmt.Errorf("send email: %w", err))
	}
	return nil
}

func (r *EmailRunner) compose(msg *message.RunnerInput) (*mail.Msg, error) {
	metadata, data, err := msg.GetMetadataAndData()
	if err != nil {
		return nil, fmt.Errorf("get metadata and data: %w", err)
	}

	to := r.cfg.To
	if value := metadata[r.cfg.ToFromMetadataKey]; r.cfg.ToFromMetadataKey != "" && value != "" {
		to, err = r.allowedRecipients(value)
		if err != nil {
			return nil, message.Permanent(err)
		}
	}
	if len(to)+len(r.cfg.Cc)+len(r.cfg.Bcc) == 0 {
		return nil, message.Permanent(errors.New("message has no recipient"))
	}

	subject := r.cfg.Subject
	if value := metadata[r.cfg.SubjectFromMetadataKey]; r.cfg.SubjectFromMetadataKey != "" && value != "" {
		if hasControl(value) {
			return nil, message.Permanent(errors.New("subject from metadata contains control characters"))
		}
		subject = value
	}

	email := mail.NewMsg()
	if err := email.From(r.cfg.From); err != nil {
		return nil, message.Permanent(fmt.Errorf("set sender: %w", err))
	}
	for _, set := range []struct {
		add       func(...string) error
		addresses []string
	}{{email.To, to}, {email.Cc, r.cfg.Cc}, {email.Bcc, r.cfg.Bcc}} {
		if len(set.addresses) == 0 {
			continue
		}
		if err := set.add(set.addresses...); err != nil {
			return nil, message.Permanent(fmt.Errorf("set recipients: %w", err))
		}
	}
	email.Subject(subject)
	email.SetBodyString(mail.ContentType(r.cfg.ContentType), string(data))

	if len(r.cfg.Attachments) > 0 {
		w := msg.GetWorkspace()
		if w == nil {
			return nil, errors.New("email attachments require a workspace")
		}
		for _, name := range r.cfg.Attachments {
			content, err := w.ReadFile(name)
			if err != nil {
				return nil, fmt.Errorf("read attachment %q: %w", name, err)
			}
			if err := email.AttachReader(path.Base(name), bytes.NewReader(content)); err != nil {
				return nil, fmt.Errorf("attach %q: %w", name, err)
			}
		}
	}
	return email, nil
}

// allowedRecipients parses a metadata address list and rejects it unless every address is allowed.
func (r *EmailRunner) allowedRecipients(value string) ([]string, error) {
	list, err := netmail.ParseAddressList(value)
	if err != nil {
		return nil, errors.New("invalid recipient list in metadata")
	}
	addresses := make([]string, 0, len(list))
	for _, item := range list {
		local, domain, found := strings.Cut(item.Address, "@")
		// Characters used by source routing could deliver outside the allowed domain.
		// Non-ASCII is refused because case folding would match look-alike domains.
		if !found || strings.Contains(domain, "@") || strings.ContainsAny(local, "%!") || !isASCII(item.Address) {
			return nil, errors.New("unsupported recipient address in metadata")
		}
		if !slices.ContainsFunc(r.cfg.AllowedRecipients, func(allowed string) bool {
			if strings.HasPrefix(allowed, "@") {
				return strings.EqualFold(allowed[1:], domain)
			}
			return strings.EqualFold(allowed, item.Address)
		}) {
			return nil, errors.New("recipient in metadata is not allowed")
		}
		addresses = append(addresses, item.Address)
	}
	return addresses, nil
}

// classify marks SMTP 5xx replies as permanent; everything else can be retried.
func classify(err error) error {
	var sendErr *mail.SendError
	if errors.As(err, &sendErr) && sendErr.ErrorCode() >= 500 {
		return message.Permanent(err)
	}
	var protocolErr *textproto.Error
	if errors.As(err, &protocolErr) && protocolErr.Code >= 500 {
		return message.Permanent(err)
	}
	return err
}

func isASCII(value string) bool {
	return !strings.ContainsFunc(value, func(r rune) bool { return r > unicode.MaxASCII })
}

func hasControl(value string) bool {
	return strings.ContainsFunc(value, unicode.IsControl)
}

// Close has nothing to release: every message uses its own connection.
func (r *EmailRunner) Close() error { return nil }

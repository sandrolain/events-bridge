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

	defaultTimeout       = 30 * time.Second
	defaultMaxRecipients = 50
	// go-mail bounds the whole transaction with one deadline, so it grows with the message.
	timePerRecipient  = 500 * time.Millisecond
	minBytesPerSecond = 100 * 1024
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
	AllowedRecipients []string `mapstructure:"allowedRecipients"`
	// MaxRecipients bounds the recipients one event can name in metadata.
	MaxRecipients int           `mapstructure:"maxRecipients" default:"50" validate:"min=0"`
	ContentType   string        `mapstructure:"contentType" default:"text/plain" validate:"omitempty,oneof=text/plain text/html"`
	Attachments   []string      `mapstructure:"attachments"`
	Timeout       time.Duration `mapstructure:"timeout" default:"30s" validate:"gt=0"`
}

// NewRunnerConfig returns the configuration with its defaults.
func NewRunnerConfig() any {
	return &RunnerConfig{TLSMode: tlsModeStartTLS, ContentType: "text/plain", Timeout: defaultTimeout, MaxRecipients: defaultMaxRecipients}
}

// EmailRunner sends the message payload as the body of an email.
type EmailRunner struct {
	cfg     RunnerConfig
	options []mail.Option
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
	if _, err := mail.NewClient(cfg.Host, options...); err != nil {
		return nil, fmt.Errorf("create SMTP client: %w", err)
	}
	return &EmailRunner{cfg: cfg, options: options}, nil
}

func (c *RunnerConfig) validate() error {
	if c.TLSMode == "" {
		c.TLSMode = tlsModeStartTLS
	}
	if c.ContentType == "" {
		c.ContentType = "text/plain"
	}
	if c.Timeout <= 0 {
		c.Timeout = defaultTimeout
	}
	if c.MaxRecipients < 0 {
		return errors.New("maxRecipients must not be negative")
	}
	if c.MaxRecipients == 0 {
		c.MaxRecipients = defaultMaxRecipients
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
	var options []mail.Option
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
	email, size, err := r.compose(msg)
	if err != nil {
		return err
	}
	recipients, err := email.GetRecipients()
	if err != nil {
		return message.Permanent(fmt.Errorf("get recipients: %w", err))
	}
	timeout := r.transactionTimeout(len(recipients), size)

	mailer, err := mail.NewClient(r.cfg.Host, append(slices.Clone(r.options), mail.WithTimeout(timeout))...)
	if err != nil {
		return fmt.Errorf("create SMTP client: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	client, err := mailer.DialToSMTPClientWithContext(ctx)
	if err != nil {
		return classify(fmt.Errorf("connect to SMTP server: %w", err))
	}
	defer func() {
		// A failed QUIT after delivery must not cause the message to be sent again.
		if closeErr := mailer.CloseWithSMTPClient(client); closeErr != nil {
			connectors.LoggerFromContext(ctx).Warn("failed to close SMTP connection", "error", closeErr)
		}
	}()

	if err := mailer.SendWithSMTPClient(client, email); err != nil {
		if email.IsDelivered() {
			connectors.LoggerFromContext(ctx).Warn("SMTP error after delivery", "error", err)
			return nil
		}
		return classify(fmt.Errorf("send email: %w", err))
	}
	return nil
}

// transactionTimeout extends the configured timeout for many recipients or a large message.
func (r *EmailRunner) transactionTimeout(recipients, size int) time.Duration {
	return r.cfg.Timeout + time.Duration(recipients)*timePerRecipient +
		time.Duration(size/minBytesPerSecond)*time.Second
}

// compose builds the message and returns the size of its body and attachments.
func (r *EmailRunner) compose(msg *message.RunnerInput) (*mail.Msg, int, error) {
	metadata, data, err := msg.GetMetadataAndData()
	if err != nil {
		return nil, 0, fmt.Errorf("get metadata and data: %w", err)
	}

	to := r.cfg.To
	if value := metadata[r.cfg.ToFromMetadataKey]; r.cfg.ToFromMetadataKey != "" && value != "" {
		to, err = r.allowedRecipients(value)
		if err != nil {
			return nil, 0, message.Permanent(err)
		}
	}
	if len(to)+len(r.cfg.Cc)+len(r.cfg.Bcc) == 0 {
		return nil, 0, message.Permanent(errors.New("message has no recipient"))
	}

	subject := r.cfg.Subject
	if value := metadata[r.cfg.SubjectFromMetadataKey]; r.cfg.SubjectFromMetadataKey != "" && value != "" {
		if hasControl(value) {
			return nil, 0, message.Permanent(errors.New("subject from metadata contains control characters"))
		}
		subject = value
	}

	email := mail.NewMsg()
	if err := email.From(r.cfg.From); err != nil {
		return nil, 0, message.Permanent(fmt.Errorf("set sender: %w", err))
	}
	for _, set := range []struct {
		add       func(...string) error
		addresses []string
	}{{email.To, to}, {email.Cc, r.cfg.Cc}, {email.Bcc, r.cfg.Bcc}} {
		if len(set.addresses) == 0 {
			continue
		}
		if err := set.add(set.addresses...); err != nil {
			return nil, 0, message.Permanent(fmt.Errorf("set recipients: %w", err))
		}
	}
	email.Subject(subject)
	email.SetBodyString(mail.ContentType(r.cfg.ContentType), string(data))

	size := len(data)
	if len(r.cfg.Attachments) > 0 {
		w := msg.GetWorkspace()
		if w == nil {
			return nil, 0, errors.New("email attachments require a workspace")
		}
		for _, name := range r.cfg.Attachments {
			content, err := w.ReadFile(name)
			if err != nil {
				// The same workspace fails the same way on every attempt.
				return nil, 0, message.Permanent(fmt.Errorf("read attachment %q: %w", name, err))
			}
			size += len(content)
			if err := email.AttachReader(path.Base(name), bytes.NewReader(content)); err != nil {
				return nil, 0, fmt.Errorf("attach %q: %w", name, err)
			}
		}
	}
	return email, size, nil
}

// allowedRecipients parses a metadata address list and rejects it unless every address is allowed.
func (r *EmailRunner) allowedRecipients(value string) ([]string, error) {
	list, err := netmail.ParseAddressList(value)
	if err != nil {
		return nil, errors.New("invalid recipient list in metadata")
	}
	if len(list) > r.cfg.MaxRecipients {
		return nil, fmt.Errorf("metadata names more than %d recipients", r.cfg.MaxRecipients)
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

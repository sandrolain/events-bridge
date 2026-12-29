package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	coapmessage "github.com/plgd-dev/go-coap/v3/message"
	coapcodes "github.com/plgd-dev/go-coap/v3/message/codes"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

// Ensure CoAPRunner implements connectors.Runner
var _ connectors.Runner = (*CoAPRunner)(nil)

type CoAPRunnerConfig struct {
	Protocol    CoAPProtocol   `mapstructure:"protocol" default:"udp" validate:"oneof=udp tcp dtls"`
	Address     string         `mapstructure:"address" validate:"required"`
	Path        string         `mapstructure:"path" validate:"required"`
	Method      string         `mapstructure:"method" validate:"required,oneof=GET POST PUT"`
	Timeout     time.Duration  `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	PSKIdentity string         `mapstructure:"pskIdentity"`
	PSK         string         `mapstructure:"psk"` // supports plain, env:VAR, or file:/abs/path
	TLS         DTLSCertConfig `mapstructure:"tls"`
}

func NewRunnerConfig() any { //nolint:revive
	return new(CoAPRunnerConfig)
}

func NewRunner(anyCfg any) (connectors.Runner, error) { //nolint:revive
	cfg, ok := anyCfg.(*CoAPRunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateRunnerSecurity(cfg); err != nil {
		return nil, err
	}
	return &CoAPRunner{
		cfg:  cfg,
		slog: slog.Default().With("context", "CoAP Runner"),
	}, nil
}

type CoAPRunner struct {
	cfg  *CoAPRunnerConfig
	slog *slog.Logger
}

func (r *CoAPRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(parent)
	if err := parent.Err(); err != nil {
		return err
	}

	metadata, data, err := msg.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("error getting metadata and data: %w", err)
	}

	method := strings.ToUpper(r.cfg.Method)
	path := r.cfg.Path
	address := r.cfg.Address
	protocol := string(r.cfg.Protocol)

	logger.Debug("executing CoAP runner request", "protocol", protocol, "address", address, "path", path, "method", method, "bodysize", len(data))

	contentFormat := coapTypeFromMetadata(metadata)

	ctx, cancel := context.WithTimeout(parent, r.cfg.Timeout)
	defer cancel()

	var code coapcodes.Code
	var payload []byte
	switch protocol {
	case string(CoAPProtocolUDP):
		code, payload, err = r.sendCoAP(ctx, method, path, address, contentFormat, data, string(CoAPProtocolUDP))
	case string(CoAPProtocolTCP):
		code, payload, err = r.sendCoAP(ctx, method, path, address, contentFormat, data, string(CoAPProtocolTCP))
	case string(CoAPProtocolDTLS):
		code, payload, err = r.sendCoAP(ctx, method, path, address, contentFormat, data, string(CoAPProtocolDTLS))
	default:
		return fmt.Errorf("unsupported coap protocol: %s", protocol)
	}
	if err != nil {
		return fmt.Errorf("error performing coap protocol: %w", err)
	}

	// Accept 2.xx success codes only
	if code/32 != 2 { // CoAP class 2 = success
		return fmt.Errorf("non-2.xx CoAP code: %v", code)
	}

	// Overwrite payload with response body (if any)
	if len(payload) > 0 {
		msg.SetData(append([]byte(nil), payload...))
	}

	// Add status code metadata (coap.status) and content-format if present
	meta := map[string]string{
		"coap.status": code.String(),
	}
	// Derive Content-Format textual representation if we got payload and format was known
	if contentFormat != 0 { // 0 = text/plain in our mapping but safe to expose
		meta["coap-content-format"] = contentFormat.String()
	}
	msg.MergeMetadata(meta)

	logger.Debug("CoAP runner request completed", "code", code, "resbodysize", len(payload))
	return nil
}

func (r *CoAPRunner) sendCoAP(ctx context.Context, method, path, address string, contentFormat coapmessage.MediaType, data []byte, protocol string) (coapcodes.Code, []byte, error) {
	var client coapClient
	var err error

	switch protocol {
	case string(CoAPProtocolUDP):
		client, err = createUDPClient(address, r.slog)
	case string(CoAPProtocolTCP):
		client, err = createTCPClient(address, r.slog)
	case string(CoAPProtocolDTLS):
		client, err = createDTLSClient(r.cfg.PSKIdentity, r.cfg.PSK, r.cfg.TLS.CertFile, r.cfg.TLS.KeyFile, address, r.slog)
	default:
		return 0, nil, fmt.Errorf("unsupported coap protocol: %s", protocol)
	}

	if err != nil {
		return 0, nil, err
	}
	defer func() {
		if err := client.Close(); err != nil {
			r.slog.Warn("failed to close CoAP client", "error", err)
		}
	}()

	// A DTLS handshake with a silent server does not observe ctx: closing the client ends it.
	stop := context.AfterFunc(ctx, func() { _ = client.Close() }) //nolint:errcheck // reported by the deferred close
	defer stop()

	resp, err := sendCoAPRequest(ctx, client, method, path, contentFormat, data)
	if err != nil {
		return 0, nil, err
	}

	return resp.Code, resp.Payload, nil
}

func (r *CoAPRunner) Close() error { //nolint:revive
	r.slog.Info("closing coap runner")
	return nil
}

// validateRunnerSecurity mirrors source/runner DTLS validation logic for runner.
func validateRunnerSecurity(cfg *CoAPRunnerConfig) error {
	if cfg.Protocol != CoAPProtocolDTLS {
		return nil
	}
	hasPSK := cfg.PSK != "" || cfg.PSKIdentity != ""
	hasCert := cfg.TLS.CertFile != "" || cfg.TLS.KeyFile != ""
	if hasPSK && hasCert {
		return fmt.Errorf("psk/pskIdentity and tls.certFile/tls.keyFile are mutually exclusive")
	}
	if !hasPSK && !hasCert {
		return fmt.Errorf("dtls requires either psk+pskIdentity or tls.certFile+tls.keyFile")
	}
	if hasPSK {
		if cfg.PSK == "" || cfg.PSKIdentity == "" {
			return fmt.Errorf("both psk and pskIdentity must be provided for DTLS PSK mode")
		}
	} else {
		if cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "" {
			return fmt.Errorf("both tls.certFile and tls.keyFile must be provided for DTLS certificate mode")
		}
	}
	return nil
}

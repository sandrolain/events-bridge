package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"sync"
	"time"

	coapmessage "github.com/plgd-dev/go-coap/v3/message"
	coapcodes "github.com/plgd-dev/go-coap/v3/message/codes"
	coapmux "github.com/plgd-dev/go-coap/v3/mux"
	coapnet "github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/options"
	coaptcp "github.com/plgd-dev/go-coap/v3/tcp"
	coapudp "github.com/plgd-dev/go-coap/v3/udp"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type SourceConfig struct {
	Protocol CoAPProtocol  `mapstructure:"protocol" default:"udp" validate:"oneof=udp tcp dtls"`
	Address  string        `mapstructure:"address" validate:"required"`
	Path     string        `mapstructure:"path" validate:"required"`
	Method   string        `mapstructure:"method" validate:"required"`
	Timeout  time.Duration `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	// MaxPayloadBytes limits the request body size in bytes (CoAP default MTU-based typical 1152)
	MaxPayloadBytes int `mapstructure:"maxPayloadBytes" default:"1152" validate:"gte=0"`
	// DTLS Pre-Shared Key identity
	PSKIdentity string `mapstructure:"pskIdentity"`
	// DTLS Pre-Shared Key secret (supports plain, env:VAR, or file:/abs/path)
	PSK string `mapstructure:"psk"`
	// Use certificate-based DTLS (mutually exclusive with PSK).
	TLS DTLSCertConfig `mapstructure:"tls"`
}

// uploadLimit stops a block-wise upload at the block that passes MaxPayloadBytes, before the
// server keeps the body in memory. Zero disables the limit.
func (c *SourceConfig) uploadLimit() options.BlockwiseMaxReceiveBodySizeOpt {
	return options.WithBlockwiseMaxReceiveBodySize(int64(c.MaxPayloadBytes))
}

// CheckHold refuses retry.maxElapsed because a caller waits for the result.
func (*SourceConfig) CheckHold() error { return connectors.ErrCallerWaiting }

func NewSourceConfig() any {
	return new(SourceConfig)
}

// NewSource creates a CoAP source from options map.
func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateSourceSecurity(cfg); err != nil {
		return nil, err
	}
	return &CoAPSource{
		cfg:    cfg,
		slog:   slog.Default().With("context", "CoAP Source"),
		stopCh: make(chan struct{}),
	}, nil
}

// validateSourceSecurity validates DTLS-related security configuration.
// Rules:
// - If protocol != dtls: ignore DTLS fields.
// - If protocol == dtls: either PSK+PSKIdentity OR (tls.certFile & tls.keyFile) must be provided.
// - PSK and cert mode are mutually exclusive.
func validateSourceSecurity(cfg *SourceConfig) error {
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

type CoAPSource struct {
	connectors.FaultGuard
	cfg        *SourceConfig
	slog       *slog.Logger
	c          chan *message.RunnerMessage
	stop       func()
	serverDone <-chan struct{}
	closeOnce  sync.Once
	stopCh     chan struct{}
}

func (s *CoAPSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true, Reply: true}
}

func (s *CoAPSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.slog = connectors.LoggerFromContext(ctx)
	s.c = make(chan *message.RunnerMessage, buffer)

	s.slog.Info("starting CoAP server", "protocol", s.cfg.Protocol, "addr", s.cfg.Address, "method", s.cfg.Method, "path", s.cfg.Path)

	router := coapmux.NewRouter()
	router.Use(loggingMiddleware)
	e := router.Handle(s.cfg.Path, coapmux.HandlerFunc(s.handleCoAP))
	if e != nil {
		err := fmt.Errorf("failed to handle CoAP path %q: %w", s.cfg.Path, e)
		return nil, err
	}

	if s.cfg.Protocol == CoAPProtocolDTLS {
		stop, done, err := buildDTLSServer(s.cfg, router, s.slog, func(op string) { s.Recover(op) }, s.Fail)
		if err != nil {
			return nil, fmt.Errorf("failed to start DTLS server: %w", err)
		}
		s.stop, s.serverDone = stop, done
	} else if err := s.startServer(router); err != nil {
		return nil, err
	}

	return s.c, nil
}

func (s *CoAPSource) startServer(router *coapmux.Router) error {
	done := make(chan struct{})
	s.serverDone = done
	var serve func() error
	switch s.cfg.Protocol {
	case CoAPProtocolUDP:
		listener, err := coapnet.NewListenUDP("udp", s.cfg.Address)
		if err != nil {
			return fmt.Errorf("failed to listen for CoAP: %w", err)
		}
		server := coapudp.NewServer(options.WithMux(router), s.cfg.uploadLimit())
		s.stop = func() {
			if err := listener.Close(); err != nil {
				s.slog.Warn("failed to close CoAP UDP listener", "err", err)
			}
			server.Stop()
		}
		serve = func() error { return server.Serve(listener) }
	case CoAPProtocolTCP:
		listener, err := coapnet.NewTCPListener("tcp", s.cfg.Address)
		if err != nil {
			return fmt.Errorf("failed to listen for CoAP: %w", err)
		}
		server := coaptcp.NewServer(options.WithMux(router), s.cfg.uploadLimit())
		s.stop = func() {
			if err := listener.Close(); err != nil {
				s.slog.Warn("failed to close CoAP TCP listener", "err", err)
			}
			server.Stop()
		}
		serve = func() error { return server.Serve(listener) }
	default:
		return fmt.Errorf("unsupported CoAP protocol %q", s.cfg.Protocol)
	}
	go func() {
		defer s.Recover("CoAP server")
		defer close(done)
		if err := serve(); err != nil {
			s.slog.Error("failed to serve CoAP", "err", err)
			select {
			case <-s.stopCh:
			default:
				s.Fail("CoAP server", err)
			}
		}
	}()
	return nil
}

const failResponseError = "failed to send CoAP response"

func (s *CoAPSource) handleCoAP(w coapmux.ResponseWriter, req *coapmux.Message) {
	defer s.Recover("CoAP request", func() {
		if err := s.setStatusResponse(w, message.ResponseStatusNak); err != nil {
			s.slog.Warn("failed to write CoAP panic response", "error", err)
		}
	})
	method := req.Code().String()
	path, err := req.Options().Path()
	if err != nil {
		s.slog.Warn("failed to get request path", "error", err)
	}

	s.slog.Debug("received CoAP request", "method", method, "path", path)

	// Validate method and path
	if err := s.validateRequest(w, method, path); err != nil {
		return
	}

	// Read and validate payload
	preloaded, err := s.readRequestBody(w, req)
	if err != nil {
		return
	}

	// Create message and send to channel
	msg := s.createCoAPMessage(req, preloaded)
	select {
	case s.c <- message.NewRunnerMessage(msg):
	case <-s.stopCh:
		return
	}

	// Wait for response and send CoAP reply
	s.sendCoAPResponse(w, msg)
}

// validateRequest checks if method and path match configuration
func (s *CoAPSource) validateRequest(w coapmux.ResponseWriter, method, path string) error {
	if s.cfg.Method != "" && method != s.cfg.Method {
		err := w.SetResponse(coapcodes.MethodNotAllowed, coapmessage.TextPlain, nil)
		if err != nil {
			s.slog.Error(failResponseError, "err", err)
		}
		return fmt.Errorf("method not allowed: %s", method)
	}

	if path != s.cfg.Path {
		err := w.SetResponse(coapcodes.NotFound, coapmessage.TextPlain, nil)
		if err != nil {
			s.slog.Error(failResponseError, "err", err)
		}
		return fmt.Errorf("path not found: %s", path)
	}

	return nil
}

// readRequestBody reads and validates the request body size
func (s *CoAPSource) readRequestBody(w coapmux.ResponseWriter, req *coapmux.Message) ([]byte, error) {
	body := req.Body()
	if body == nil {
		return nil, nil
	}

	var buf bytes.Buffer
	if s.cfg.MaxPayloadBytes > 0 {
		lr := &io.LimitedReader{R: body, N: int64(s.cfg.MaxPayloadBytes) + 1}
		n, err := buf.ReadFrom(lr)
		if err != nil {
			s.slog.Warn("failed to read from limited reader", "error", err)
		}
		if n > int64(s.cfg.MaxPayloadBytes) {
			if err := w.SetResponse(coapcodes.RequestEntityTooLarge, coapmessage.TextPlain, nil); err != nil {
				s.slog.Error(failResponseError, "err", err)
			}
			return nil, fmt.Errorf("payload too large: %d bytes", n)
		}
	} else {
		if _, err := buf.ReadFrom(body); err != nil {
			s.slog.Warn("failed to read from body", "error", err)
		}
	}

	return buf.Bytes(), nil
}

// createCoAPMessage copies the request into a CoAPMessage. The channels hold one result each, so
// a settlement returns even when the handler stopped waiting after a timeout.
func (s *CoAPSource) createCoAPMessage(req *coapmux.Message, data []byte) *CoAPMessage {
	return &CoAPMessage{
		id:       req.Token(),
		metadata: metadataFromOptions(req.Options()),
		data:     data,
		done:     make(chan message.ResponseStatus, 1),
		reply:    make(chan *message.Reply, 1),
	}
}

// sendCoAPResponse waits for response and sends CoAP reply
func (s *CoAPSource) sendCoAPResponse(w coapmux.ResponseWriter, msg *CoAPMessage) {
	r, status, timeout := message.AwaitReplyOrStatus(s.cfg.Timeout, msg.done, msg.reply)

	var err error
	if timeout {
		err = w.SetResponse(coapcodes.GatewayTimeout, coapmessage.TextPlain, nil)
	} else if r != nil {
		contentFormat := coapTypeFromMetadata(r.Metadata)
		code, codeErr := coapCodeForReply(r.Metadata)
		if codeErr != nil {
			s.slog.Error("invalid reply status", "error", codeErr)
			code = coapcodes.InternalServerError
		}
		err = w.SetResponse(code, contentFormat, bytes.NewReader(r.Data))
	} else if status != nil {
		err = s.setStatusResponse(w, *status)
	}

	if err != nil {
		s.slog.Error("failed to set CoAP response", "err", err)
	}
}

// coapCodeForReply maps the neutral reply.status to a CoAP response code. Without a status, a
// reply carries content (Content).
func coapCodeForReply(metadata map[string]string) (coapcodes.Code, error) {
	status, set, err := message.ReplyStatus(metadata)
	if err != nil {
		return coapcodes.InternalServerError, err
	}
	switch {
	case !set:
		return coapcodes.Content, nil
	case status >= 500:
		return coapcodes.InternalServerError, nil
	case status >= 400:
		return coapcodes.BadRequest, nil
	case status == 204 || status == 202:
		return coapcodes.Changed, nil
	default:
		return coapcodes.Content, nil
	}
}

// setStatusResponse converts message status to CoAP response code
func (s *CoAPSource) setStatusResponse(w coapmux.ResponseWriter, status message.ResponseStatus) error {
	switch status {
	case message.ResponseStatusAck:
		return w.SetResponse(coapcodes.Changed, coapmessage.TextPlain, nil)
	case message.ResponseStatusNak:
		return w.SetResponse(coapcodes.InternalServerError, coapmessage.TextPlain, nil)
	default:
		return w.SetResponse(coapcodes.InternalServerError, coapmessage.TextPlain, nil)
	}
}

func (s *CoAPSource) Close() error {
	s.closeOnce.Do(func() {
		close(s.stopCh)
		if s.stop != nil {
			s.stop()
			<-s.serverDone
		}
	})
	return nil
}

// Middleware function, which will be called for each request.
func loggingMiddleware(next coapmux.Handler) coapmux.Handler {
	return coapmux.HandlerFunc(func(w coapmux.ResponseWriter, r *coapmux.Message) {
		// Avoid logging full message payloads to prevent sensitive data leakage
		p, err := r.Options().Path()
		if err != nil {
			log.Printf("Failed to get path: %v", err)
		}
		log.Printf("ClientAddress %v, Code %v, Path %v\n", w.Conn().RemoteAddr(), r.Code(), p)
		next.ServeCOAP(w, r)
	})
}

func coapTypeFromContentType(ct string) coapmessage.MediaType {
	b := []byte(ct)
	b = bytes.ToLower(bytes.TrimSpace(b))
	if len(b) == 0 {
		return coapmessage.TextPlain
	}
	if i := bytes.IndexByte(b, ';'); i >= 0 {
		b = bytes.TrimSpace(b[:i])
	}

	switch string(b) {
	case "text/plain":
		return coapmessage.TextPlain
	case "application/json", "text/json", "application/ld+json", "application/problem+json", "application/senml+json":
		return coapmessage.AppJSON
	case "application/cbor", "application/senml+cbor":
		return coapmessage.AppCBOR
	case "application/xml", "text/xml":
		return coapmessage.AppXML
	case "application/link-format":
		return coapmessage.AppLinkFormat
	case "application/octet-stream":
		return coapmessage.AppOctets
	default:
		return coapmessage.TextPlain
	}
}

func coapTypeFromMetadata(md map[string]string) coapmessage.MediaType {
	for k, v := range md {
		if bytes.EqualFold([]byte(k), []byte("Content-Type")) {
			return coapTypeFromContentType(v)
		}
	}
	return coapmessage.TextPlain
}

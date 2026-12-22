package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultTraceShutdownTimeout = 5 * time.Second
	traceProtocolHTTP           = "http"
	traceProtocolGRPC           = "grpc"
)

// TracesConfig controls optional OpenTelemetry trace export.
type TracesConfig struct {
	Enabled         bool     `yaml:"enabled" json:"enabled"`
	Protocol        string   `yaml:"protocol" json:"protocol" validate:"omitempty,oneof=http grpc"`
	Endpoint        string   `yaml:"endpoint" json:"endpoint"`
	ServiceName     string   `yaml:"serviceName" json:"serviceName"`
	SamplingRatio   *float64 `yaml:"samplingRatio" json:"samplingRatio"`
	ShutdownTimeout string   `yaml:"shutdownTimeout" json:"shutdownTimeout"`
}

// TracerSet contains the tracer provider and the deliberately narrow W3C
// propagator used by the bridge. Baggage is not enabled.
type TracerSet struct {
	Provider        *sdktrace.TracerProvider
	Tracer          trace.Tracer
	Propagator      propagation.TextMapPropagator
	Shutdown        func() error
	ShutdownTimeout time.Duration
	sampling        string
}

type trustedRemoteContextKey struct{}

// WithTrustedRemoteContext marks an extracted remote parent as trusted for
// its W3C sampled decision. Untrusted sources use the configured local ratio.
func WithTrustedRemoteContext(ctx context.Context, trusted bool) context.Context {
	return context.WithValue(ctx, trustedRemoteContextKey{}, trusted)
}

type trustAwareSampler struct {
	parent sdktrace.Sampler
	root   sdktrace.Sampler
}

type loggingSpanExporter struct {
	sdktrace.SpanExporter
	logger *slog.Logger
}

func (e loggingSpanExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	err := e.SpanExporter.ExportSpans(ctx, spans)
	if err != nil {
		e.logger.Error("failed to export telemetry traces", "error", err, "span_count", len(spans))
	}
	return err
}

func (s trustAwareSampler) ShouldSample(parameters sdktrace.SamplingParameters) sdktrace.SamplingResult {
	parent := trace.SpanContextFromContext(parameters.ParentContext)
	if parent.IsRemote() {
		trusted, ok := parameters.ParentContext.Value(trustedRemoteContextKey{}).(bool)
		if !ok || !trusted {
			return s.root.ShouldSample(parameters)
		}
	}
	return s.parent.ShouldSample(parameters)
}

func (s trustAwareSampler) Description() string {
	return "TrustAware{" + s.parent.Description() + "}"
}

// NewTraces creates an opt-in OTLP trace provider. A nil TracerSet and no-op
// shutdown are returned when tracing is disabled.
func NewTraces(cfg TracesConfig, logger *slog.Logger) (*TracerSet, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	if logger == nil {
		return nil, fmt.Errorf("traces logger cannot be nil")
	}
	protocol, ratio, shutdownTimeout, serviceName, endpoint, err := normalizeTracesConfig(cfg)
	if err != nil {
		return nil, err
	}
	exporter, err := newTraceExporter(protocol, endpoint)
	if err != nil {
		return nil, fmt.Errorf("create OTLP/%s trace exporter: %w", protocol, err)
	}
	rootSampler := sdktrace.TraceIDRatioBased(ratio)
	sampler := trustAwareSampler{parent: sdktrace.ParentBased(rootSampler), root: rootSampler}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(loggingSpanExporter{SpanExporter: exporter, logger: logger}),
		sdktrace.WithSampler(sampler),
		sdktrace.WithResource(resource.NewWithAttributes("", attribute.String("service.name", serviceName))),
	)
	set := &TracerSet{
		Provider:        provider,
		Tracer:          provider.Tracer("github.com/sandrolain/events-bridge/src/bridge"),
		Propagator:      propagation.TraceContext{},
		ShutdownTimeout: shutdownTimeout,
		sampling:        sampler.Description(),
	}
	set.Shutdown = func() error {
		return shutdownTracerProvider(provider, logger, shutdownTimeout)
	}
	return set, nil
}

func shutdownTracerProvider(provider *sdktrace.TracerProvider, logger *slog.Logger, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := provider.Shutdown(ctx); err != nil {
		logger.Error("failed to shut down telemetry traces", "error", err, "timeout", timeout)
		return err
	}
	return nil
}

func normalizeTracesConfig(cfg TracesConfig) (string, float64, time.Duration, string, string, error) {
	protocol := strings.ToLower(strings.TrimSpace(cfg.Protocol))
	if protocol == "" {
		protocol = traceProtocolHTTP
	}
	if protocol != traceProtocolHTTP && protocol != traceProtocolGRPC {
		return "", 0, 0, "", "", fmt.Errorf("traces protocol must be http or grpc")
	}
	ratio := 1.0
	if cfg.SamplingRatio != nil {
		ratio = *cfg.SamplingRatio
	}
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 || ratio > 1 {
		return "", 0, 0, "", "", fmt.Errorf("traces samplingRatio must be between 0 and 1")
	}
	shutdownTimeout, err := parseDuration("traces shutdownTimeout", cfg.ShutdownTimeout, defaultTraceShutdownTimeout)
	if err != nil {
		return "", 0, 0, "", "", err
	}
	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	}
	if serviceName == "" {
		serviceName = "events-bridge"
	}
	return protocol, ratio, shutdownTimeout, serviceName, strings.TrimSpace(cfg.Endpoint), nil
}

// ValidateTracesConfig checks enabled tracing settings without creating an exporter.
func ValidateTracesConfig(cfg TracesConfig) error {
	if !cfg.Enabled {
		return nil
	}
	protocol, _, _, _, endpoint, err := normalizeTracesConfig(cfg)
	if err != nil {
		return err
	}
	return validateTraceEndpoint(protocol, endpoint)
}

func validateTraceEndpoint(protocol, endpoint string) error {
	if endpoint == "" {
		return nil
	}
	if protocol == traceProtocolGRPC {
		return validateGRPCEndpoint(endpoint)
	}
	parsed, err := url.ParseRequestURI(endpoint)
	if err != nil || (parsed.Scheme != traceProtocolHTTP && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("traces endpoint must be a valid OTLP/HTTP URL")
	}
	return nil
}

func newTraceExporter(protocol, endpoint string) (sdktrace.SpanExporter, error) {
	if err := validateTraceEndpoint(protocol, endpoint); err != nil {
		return nil, err
	}
	ctx := context.Background()
	if protocol == traceProtocolHTTP {
		options := make([]otlptracehttp.Option, 0, 1)
		if endpoint != "" {
			parsed, err := url.ParseRequestURI(endpoint)
			if err != nil {
				return nil, err
			}
			if parsed.Path == "" || parsed.Path == "/" {
				parsed.Path = "/v1/traces"
			}
			options = append(options, otlptracehttp.WithEndpointURL(parsed.String()))
		}
		return otlptracehttp.New(ctx, options...)
	}
	options := make([]otlptracegrpc.Option, 0, 1)
	if endpoint != "" {
		options = append(options, otlptracegrpc.WithEndpoint(endpoint))
	}
	return otlptracegrpc.New(ctx, options...)
}

func validateGRPCEndpoint(endpoint string) error {
	if strings.Contains(endpoint, "://") || strings.Contains(endpoint, "/") {
		return fmt.Errorf("traces endpoint for gRPC must be host:port")
	}
	host, portText, err := net.SplitHostPort(endpoint)
	port, portErr := strconv.Atoi(portText)
	if err != nil || host == "" || portErr != nil || port < 1 || port > 65535 {
		return fmt.Errorf("traces endpoint for gRPC must be a valid host:port")
	}
	return nil
}

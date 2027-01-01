package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
)

const (
	defaultExportInterval  = time.Minute
	defaultExportTimeout   = 10 * time.Second
	defaultShutdownTimeout = 5 * time.Second
)

var durationHistogramBoundaries = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// MetricsConfig controls optional OTLP/HTTP metric export.
type MetricsConfig struct {
	Enabled         bool   `yaml:"enabled" json:"enabled"`
	Endpoint        string `yaml:"endpoint" json:"endpoint"`
	ServiceName     string `yaml:"serviceName" json:"serviceName"`
	ExportInterval  string `yaml:"exportInterval" json:"exportInterval"`
	ExportTimeout   string `yaml:"exportTimeout" json:"exportTimeout"`
	ShutdownTimeout string `yaml:"shutdownTimeout" json:"shutdownTimeout"`
}

// Observer records bridge-boundary metrics. A nil observer is treated as no-op.
type Observer interface {
	Enabled() bool
	ShutdownTimeout() time.Duration
	RunnerCall(index int, runnerType string, duration time.Duration)
	RunnerInFlight(index int, runnerType string, delta int64)
	RunnerOutcome(index int, runnerType, outcome string)
	PipelineDuration(outcome string, duration time.Duration)
	Settlement(sourceType, operation, capability, result string)
}

// PipelineLifecycleObserver records supervisor-level pipeline transitions.
type PipelineLifecycleObserver interface {
	PipelineRestart(name string)
	PipelineState(name, state string)
}

// RequestMetricsObserver records HTTP request queueing, outcomes and saturation
// with fixed low-cardinality labels.
type RequestMetricsObserver interface {
	HTTPRequestQueue(duration time.Duration)
	HTTPRequestOutcome(outcome string)
	HTTPRequestSaturation(reason string)
}

// RunnerWaitObserver records the events that wait to call a runner again after a temporary error.
type RunnerWaitObserver interface {
	RunnerWaiting(index int, runnerType string, delta int64)
}

type AfterReplyObserver interface {
	AfterReplyOutcome(outcome string)
	AfterReplyQueueDepth(delta int64)
}

// OnFailureObserver records the outcome of failed messages sent to onFailure destinations.
type OnFailureObserver interface {
	OnFailureOutcome(outcome string)
}

// DeduplicationObserver is optionally implemented by observers that count skipped events.
type DeduplicationObserver interface {
	DeduplicationOutcome(outcome string)
}

// Event emit outcomes.
const (
	EventEmitStored = "stored"
	EventEmitFailed = localOutcomeFailed
)

// EventEmitObserver is optionally implemented by observers that count derived events.
type EventEmitObserver interface{ EventEmit(outcome string) }

// BrokerStats is a snapshot of the derived event queues and writer failures.
type BrokerStats struct {
	Queues                                    map[string]BrokerQueueStats
	Commits, CommitErrors, CheckpointFailures uint64
}

// BrokerQueueStats counts the events of one subscription queue.
type BrokerQueueStats struct {
	Pending int `json:"pending"`
	Delayed int `json:"delayed"`
	Dead    int `json:"dead"`
}

// BrokerStatsObserver is optionally implemented by observers that publish broker statistics.
type BrokerStatsObserver interface {
	RegisterBrokerStatsReader(func() BrokerStats) func()
}

// Deduplication outcomes.
const (
	DeduplicationDuplicate = "duplicate"
	DeduplicationInFlight  = "in_flight"
	DeduplicationFull      = "full"
	DeduplicationNoKey     = "no_key"
)

func normalizeDeduplicationOutcome(outcome string) string {
	switch outcome {
	case DeduplicationDuplicate, DeduplicationInFlight, DeduplicationFull, DeduplicationNoKey:
		return outcome
	default:
		return "other"
	}
}

func normalizeOnFailureOutcome(outcome string) string {
	switch outcome {
	case "delivered", "failed":
		return outcome
	default:
		return "unknown"
	}
}

const afterReplySucceeded = "succeeded"

func normalizeAfterReplyOutcome(outcome string) string {
	switch outcome {
	case afterReplySucceeded, "failed", "filtered", "dropped", "cancelled":
		return outcome
	default:
		return "unknown"
	}
}

type requestMetricsContextKey struct{}

const (
	requestOutcomeFailed  = "failed"
	requestOutcomeUnknown = "unknown"
)

func WithRequestMetricsObserver(ctx context.Context, observer Observer) context.Context {
	if requestObserver, ok := observer.(RequestMetricsObserver); ok {
		return context.WithValue(ctx, requestMetricsContextKey{}, requestObserver)
	}
	return ctx
}

func RequestMetricsObserverFromContext(ctx context.Context) RequestMetricsObserver {
	observer, ok := ctx.Value(requestMetricsContextKey{}).(RequestMetricsObserver)
	if !ok {
		return nil
	}
	return observer
}

type metrics struct {
	provider                 *sdkmetric.MeterProvider
	logger                   *slog.Logger
	shutdown                 time.Duration
	calls                    metric.Int64Counter
	admitted                 metric.Int64Counter
	publications             metric.Int64Counter
	duration                 metric.Float64Histogram
	inFlight                 metric.Int64UpDownCounter
	waiting                  metric.Int64UpDownCounter
	outcomes                 metric.Int64Counter
	pipeline                 metric.Float64Histogram
	settlement               metric.Int64Counter
	afterReplyOutcomes       metric.Int64Counter
	afterReplyDepth          metric.Int64UpDownCounter
	onFailureOutcomes        metric.Int64Counter
	dedupOutcomes            metric.Int64Counter
	eventEmits               metric.Int64Counter
	brokerPending            metric.Int64ObservableGauge
	brokerDelayed            metric.Int64ObservableGauge
	brokerDead               metric.Int64ObservableGauge
	brokerCommitErrors       metric.Int64ObservableCounter
	brokerCheckpointFailures metric.Int64ObservableCounter
	brokerStatsReader        func() BrokerStats
	brokerStatsMu            sync.RWMutex
	restarts                 metric.Int64Counter
	state                    metric.Int64UpDownCounter
	pipelineName             string
	stateMu                  *sync.Mutex
	states                   map[string]string
	requestQueue             metric.Float64Histogram
	requestOutcomes          metric.Int64Counter
	requestSaturation        metric.Int64Counter
	runnerAttrs              sync.Map
	pipelineAttrs            sync.Map
	settlementAttrs          sync.Map
	publicationAttrs         sync.Map
}

type runnerMetricKey struct {
	index   int
	typeVal string
	outcome string
}

type settlementMetricKey struct {
	sourceType string
	operation  string
	capability string
	result     string
}

type noopObserver struct{}

func NoopObserver() Observer { return noopObserver{} }

func (noopObserver) Enabled() bool                             { return false }
func (noopObserver) ShutdownTimeout() time.Duration            { return defaultShutdownTimeout }
func (noopObserver) RunnerCall(int, string, time.Duration)     {}
func (noopObserver) RunnerInFlight(int, string, int64)         {}
func (noopObserver) RunnerOutcome(int, string, string)         {}
func (noopObserver) PipelineDuration(string, time.Duration)    {}
func (noopObserver) Settlement(string, string, string, string) {}
func (noopObserver) HTTPRequestQueue(time.Duration)            {}
func (noopObserver) HTTPRequestOutcome(string)                 {}
func (noopObserver) HTTPRequestSaturation(string)              {}

// NewMetrics returns a no-op observer without initializing the SDK when disabled.
func NewMetrics(cfg MetricsConfig, logger *slog.Logger) (Observer, func() error, error) {
	if !cfg.Enabled {
		return noopObserver{}, func() error { return nil }, nil
	}
	if logger == nil {
		return nil, nil, fmt.Errorf("metrics logger cannot be nil")
	}

	interval, exportTimeout, shutdownTimeout, endpoint, err := metricsConfigValues(cfg)
	if err != nil {
		return nil, nil, err
	}

	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	}
	if serviceName == "" {
		serviceName = "events-bridge"
	}

	exporterOptions := []otlpmetrichttp.Option{otlpmetrichttp.WithTimeout(exportTimeout)}
	if endpoint != "" {
		exporterOptions = append(exporterOptions, otlpmetrichttp.WithEndpointURL(endpoint))
	}
	exporter, err := otlpmetrichttp.New(context.Background(), exporterOptions...)
	if err != nil {
		return nil, nil, fmt.Errorf("create OTLP metrics exporter: %w", err)
	}
	reader := sdkmetric.NewPeriodicReader(
		&loggingExporter{Exporter: exporter, logger: logger},
		sdkmetric.WithInterval(interval),
		sdkmetric.WithTimeout(exportTimeout),
	)
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
		sdkmetric.WithResource(resource.NewWithAttributes("", attribute.String("service.name", serviceName))),
		sdkmetric.WithView(
			sdkmetric.NewView(
				sdkmetric.Instrument{Name: "eventsbridge.runner.duration"},
				sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{Boundaries: durationHistogramBoundaries}},
			),
			sdkmetric.NewView(
				sdkmetric.Instrument{Name: "eventsbridge.pipeline.duration"},
				sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{Boundaries: durationHistogramBoundaries}},
			),
		),
	)

	observer, err := newMetrics(provider, logger, interval, exportTimeout, shutdownTimeout)
	if err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if shutdownErr := provider.Shutdown(ctx); shutdownErr != nil {
			logger.Error("failed to shut down telemetry metrics after initialization error", "error", shutdownErr)
		}
		return nil, nil, err
	}
	return observer, observer.Shutdown, nil
}

// ValidateMetricsConfig checks enabled metrics settings without creating an exporter.
func ValidateMetricsConfig(cfg MetricsConfig) error {
	if !cfg.Enabled {
		return nil
	}
	_, _, _, _, err := metricsConfigValues(cfg)
	return err
}

func metricsConfigValues(cfg MetricsConfig) (time.Duration, time.Duration, time.Duration, string, error) {
	interval, err := parseDuration("exportInterval", cfg.ExportInterval, defaultExportInterval)
	if err != nil {
		return 0, 0, 0, "", err
	}
	exportTimeout, err := parseDuration("exportTimeout", cfg.ExportTimeout, defaultExportTimeout)
	if err != nil {
		return 0, 0, 0, "", err
	}
	if exportTimeout > interval {
		return 0, 0, 0, "", fmt.Errorf("metrics exportTimeout must not exceed exportInterval")
	}
	shutdownTimeout, err := parseDuration("shutdownTimeout", cfg.ShutdownTimeout, defaultShutdownTimeout)
	if err != nil {
		return 0, 0, 0, "", err
	}
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint != "" {
		if err := validateEndpoint(endpoint); err != nil {
			return 0, 0, 0, "", err
		}
	} else if err := validateEnvironmentEndpoint(); err != nil {
		return 0, 0, 0, "", err
	}

	return interval, exportTimeout, shutdownTimeout, endpoint, nil
}

func parseDuration(name, value string, fallback time.Duration) (time.Duration, error) {
	if strings.TrimSpace(value) == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("metrics %s must be a positive duration", name)
	}
	return duration, nil
}

func validateEndpoint(value string) error {
	parsed, err := url.ParseRequestURI(value)
	if err != nil || (parsed.Scheme != traceProtocolHTTP && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("metrics endpoint must be a valid HTTP or HTTPS OTLP/HTTP URL")
	}
	return nil
}

func validateEnvironmentEndpoint() error {
	metricsEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
	endpoint := metricsEndpoint
	if endpoint == "" {
		endpoint = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
		if endpoint != "" {
			endpoint = strings.TrimRight(endpoint, "/") + "/v1/metrics"
		}
	}
	if endpoint == "" {
		return fmt.Errorf("metrics are enabled but no endpoint is configured; set telemetry.metrics.endpoint or an OTEL_EXPORTER_OTLP endpoint")
	}
	return validateEndpoint(endpoint)
}

func newMetrics(provider *sdkmetric.MeterProvider, logger *slog.Logger, interval, timeout, shutdown time.Duration) (*metrics, error) {
	meter := provider.Meter("github.com/sandrolain/events-bridge/src/bridge")
	var result metrics
	result.provider, result.logger = provider, logger
	result.shutdown = shutdown
	var err error
	if result.calls, err = meter.Int64Counter("eventsbridge.runner.calls"); err != nil {
		return nil, err
	}
	if result.admitted, err = meter.Int64Counter("eventsbridge.pipeline.admitted"); err != nil {
		return nil, err
	}
	if result.publications, err = meter.Int64Counter("eventsbridge.publication.outcomes"); err != nil {
		return nil, err
	}
	if result.duration, err = meter.Float64Histogram("eventsbridge.runner.duration", metric.WithUnit("s")); err != nil {
		return nil, err
	}
	if result.inFlight, err = meter.Int64UpDownCounter("eventsbridge.runner.in_flight"); err != nil {
		return nil, err
	}
	if result.waiting, err = meter.Int64UpDownCounter("eventsbridge.runner.waiting"); err != nil {
		return nil, err
	}
	if result.outcomes, err = meter.Int64Counter("eventsbridge.runner.outcomes"); err != nil {
		return nil, err
	}
	if result.pipeline, err = meter.Float64Histogram("eventsbridge.pipeline.duration", metric.WithUnit("s")); err != nil {
		return nil, err
	}
	if result.settlement, err = meter.Int64Counter("eventsbridge.settlement.outcomes"); err != nil {
		return nil, err
	}
	if result.requestQueue, err = meter.Float64Histogram("eventsbridge.http.request.queue", metric.WithUnit("s")); err != nil {
		return nil, err
	}
	if result.requestOutcomes, err = meter.Int64Counter("eventsbridge.http.request.outcomes"); err != nil {
		return nil, err
	}
	if result.requestSaturation, err = meter.Int64Counter("eventsbridge.http.request.saturation"); err != nil {
		return nil, err
	}
	if result.afterReplyOutcomes, err = meter.Int64Counter("eventsbridge.after_reply.outcomes"); err != nil {
		return nil, err
	}
	if result.afterReplyDepth, err = meter.Int64UpDownCounter("eventsbridge.after_reply.queue.depth"); err != nil {
		return nil, err
	}
	if result.onFailureOutcomes, err = meter.Int64Counter("eventsbridge.on_failure.outcomes"); err != nil {
		return nil, err
	}
	if result.dedupOutcomes, err = meter.Int64Counter("eventsbridge.deduplication.outcomes"); err != nil {
		return nil, err
	}
	if result.eventEmits, err = meter.Int64Counter("eventsbridge.event.emits"); err != nil {
		return nil, err
	}
	if result.brokerPending, err = meter.Int64ObservableGauge("eventsbridge.broker.queue.pending"); err != nil {
		return nil, err
	}
	if result.brokerDelayed, err = meter.Int64ObservableGauge("eventsbridge.broker.queue.delayed"); err != nil {
		return nil, err
	}
	if result.brokerDead, err = meter.Int64ObservableGauge("eventsbridge.broker.queue.dead"); err != nil {
		return nil, err
	}
	if result.brokerCommitErrors, err = meter.Int64ObservableCounter("eventsbridge.broker.commit.errors"); err != nil {
		return nil, err
	}
	if result.brokerCheckpointFailures, err = meter.Int64ObservableCounter("eventsbridge.broker.checkpoint.failures"); err != nil {
		return nil, err
	}
	if _, err = meter.RegisterCallback(result.observeBrokerStats, result.brokerPending, result.brokerDelayed, result.brokerDead, result.brokerCommitErrors, result.brokerCheckpointFailures); err != nil {
		return nil, err
	}
	if result.restarts, err = meter.Int64Counter("eventsbridge.pipeline.restarts"); err != nil {
		return nil, err
	}
	if result.state, err = meter.Int64UpDownCounter("eventsbridge.pipeline.state"); err != nil {
		return nil, err
	}
	result.states = make(map[string]string)
	result.stateMu = &sync.Mutex{}
	return &result, nil
}

func (m *metrics) ForPipeline(name string) *metrics {
	if name == "" {
		return m
	}
	return &metrics{provider: m.provider, logger: m.logger, shutdown: m.shutdown, calls: m.calls, admitted: m.admitted,
		publications: m.publications, duration: m.duration, inFlight: m.inFlight, waiting: m.waiting, outcomes: m.outcomes, pipeline: m.pipeline,
		settlement: m.settlement, afterReplyOutcomes: m.afterReplyOutcomes, afterReplyDepth: m.afterReplyDepth,
		onFailureOutcomes: m.onFailureOutcomes, dedupOutcomes: m.dedupOutcomes, requestQueue: m.requestQueue,
		eventEmits: m.eventEmits, brokerPending: m.brokerPending, brokerDelayed: m.brokerDelayed, brokerDead: m.brokerDead,
		brokerCommitErrors: m.brokerCommitErrors, brokerCheckpointFailures: m.brokerCheckpointFailures,
		requestOutcomes: m.requestOutcomes, requestSaturation: m.requestSaturation, restarts: m.restarts, state: m.state,
		pipelineName: name, runnerAttrs: sync.Map{}, pipelineAttrs: sync.Map{}, settlementAttrs: sync.Map{},
		publicationAttrs: sync.Map{}, states: m.states, stateMu: m.stateMu}
}

func (m *metrics) PipelineRestart(name string) {
	m.restarts.Add(context.Background(), 1, m.pipelineAttrsFor(name, ""))
}

func (m *metrics) PipelineState(name, state string) {
	m.stateMu.Lock()
	previous := m.states[name]
	if previous == state {
		m.stateMu.Unlock()
		return
	}
	m.states[name] = state
	m.stateMu.Unlock()
	if previous != "" {
		m.state.Add(context.Background(), -1, m.pipelineAttrsFor(name, previous))
	}
	m.state.Add(context.Background(), 1, m.pipelineAttrsFor(name, state))
}

func (m *metrics) pipelineAttrsFor(name, state string) metric.MeasurementOption {
	attrs := []attribute.KeyValue{}
	if name != "" {
		attrs = append(attrs, attribute.String("pipeline.name", name))
	}
	if state != "" {
		attrs = append(attrs, attribute.String("state", state))
	}
	return metric.WithAttributes(attrs...)
}

func (m *metrics) measurementOptions(attrs ...attribute.KeyValue) metric.MeasurementOption {
	if m.pipelineName != "" {
		attrs = append(attrs, attribute.String("pipeline.name", m.pipelineName))
	}
	if len(attrs) == 0 {
		return nil
	}
	return metric.WithAttributes(attrs...)
}

func (m *metrics) HTTPRequestQueue(duration time.Duration) {
	if option := m.measurementOptions(); option != nil {
		m.requestQueue.Record(context.Background(), duration.Seconds(), option)
		return
	}
	m.requestQueue.Record(context.Background(), duration.Seconds())
}

func (m *metrics) HTTPRequestOutcome(outcome string) {
	m.requestOutcomes.Add(context.Background(), 1, m.measurementOptions(attribute.String("outcome", normalizeRequestOutcome(outcome))))
}

func (m *metrics) HTTPRequestSaturation(reason string) {
	m.requestSaturation.Add(context.Background(), 1, m.measurementOptions(attribute.String("reason", normalizeSaturationReason(reason))))
}

func normalizeRequestOutcome(outcome string) string {
	switch outcome {
	case "success", "application_error", "client_error", requestOutcomeFailed, "filtered", "cancelled", "rate_limited", "saturated", "shutdown", "timeout":
		return outcome
	default:
		return requestOutcomeUnknown
	}
}

func normalizeSaturationReason(reason string) string {
	switch reason {
	case "rate_limited", "concurrent", "shutdown", "timeout":
		return reason
	default:
		return requestOutcomeUnknown
	}
}

func (m *metrics) RunnerCall(index int, runnerType string, duration time.Duration) {
	ctx := context.Background()
	options := m.runnerOptions(index, runnerType)
	m.calls.Add(ctx, 1, options)
	m.duration.Record(ctx, duration.Seconds(), options)
}

func (m *metrics) EventAdmitted() {
	if option := m.measurementOptions(); option != nil {
		m.admitted.Add(context.Background(), 1, option)
		return
	}
	m.admitted.Add(context.Background(), 1)
}

func (m *metrics) Publication(outcome string) {
	if outcome != "succeeded" && outcome != requestOutcomeFailed {
		outcome = requestOutcomeUnknown
	}
	m.publications.Add(context.Background(), 1, m.publicationOptions(outcome))
}

func (*metrics) Enabled() bool                    { return true }
func (m *metrics) ShutdownTimeout() time.Duration { return m.shutdown }

func (m *metrics) RunnerInFlight(index int, runnerType string, delta int64) {
	m.inFlight.Add(context.Background(), delta, m.runnerOptions(index, runnerType))
}

func (m *metrics) RunnerWaiting(index int, runnerType string, delta int64) {
	m.waiting.Add(context.Background(), delta, m.runnerOptions(index, runnerType))
}

func (m *metrics) RunnerOutcome(index int, runnerType, outcome string) {
	m.outcomes.Add(context.Background(), 1, m.runnerOutcomeOptions(index, runnerType, outcome))
}

func (m *metrics) PipelineDuration(outcome string, duration time.Duration) {
	m.pipeline.Record(context.Background(), duration.Seconds(), m.pipelineOptions(outcome))
}

func (m *metrics) Settlement(sourceType, operation, capability, result string) {
	m.settlement.Add(context.Background(), 1, m.settlementOptions(sourceType, operation, capability, result))
}

func (m *metrics) runnerOptions(index int, runnerType string) metric.MeasurementOption {
	key := runnerMetricKey{index: index, typeVal: runnerType}
	if options, ok := m.runnerAttrs.Load(key); ok {
		if cached, valid := options.(metric.MeasurementOption); valid {
			return cached
		}
	}
	attrs := []attribute.KeyValue{attribute.Int("runner_index", index), attribute.String("runner_type", runnerType)}
	if m.pipelineName != "" {
		attrs = append(attrs, attribute.String("pipeline.name", m.pipelineName))
	}
	created := metric.WithAttributeSet(attribute.NewSet(attrs...))
	options, _ := m.runnerAttrs.LoadOrStore(key, created)
	if cached, valid := options.(metric.MeasurementOption); valid {
		return cached
	}
	return created
}

func (m *metrics) runnerOutcomeOptions(index int, runnerType, outcome string) metric.MeasurementOption {
	key := runnerMetricKey{index: index, typeVal: runnerType, outcome: outcome}
	if options, ok := m.runnerAttrs.Load(key); ok {
		if cached, valid := options.(metric.MeasurementOption); valid {
			return cached
		}
	}
	attrs := []attribute.KeyValue{attribute.Int("runner_index", index), attribute.String("runner_type", runnerType), attribute.String("outcome", outcome)}
	if m.pipelineName != "" {
		attrs = append(attrs, attribute.String("pipeline.name", m.pipelineName))
	}
	created := metric.WithAttributeSet(attribute.NewSet(attrs...))
	options, _ := m.runnerAttrs.LoadOrStore(key, created)
	if cached, valid := options.(metric.MeasurementOption); valid {
		return cached
	}
	return created
}

func (m *metrics) pipelineOptions(outcome string) metric.MeasurementOption {
	if m.pipelineName != "" {
		return metric.WithAttributes(attribute.String("outcome", outcome), attribute.String("pipeline.name", m.pipelineName))
	}
	if options, ok := m.pipelineAttrs.Load(outcome); ok {
		if cached, valid := options.(metric.MeasurementOption); valid {
			return cached
		}
	}
	created := metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", outcome)))
	options, _ := m.pipelineAttrs.LoadOrStore(outcome, created)
	if cached, valid := options.(metric.MeasurementOption); valid {
		return cached
	}
	return created
}

func (m *metrics) settlementOptions(sourceType, operation, capability, result string) metric.MeasurementOption {
	key := settlementMetricKey{sourceType, operation, capability, result}
	if options, ok := m.settlementAttrs.Load(key); ok {
		if cached, valid := options.(metric.MeasurementOption); valid {
			return cached
		}
	}
	attrs := []attribute.KeyValue{attribute.String("source_type", sourceType), attribute.String("operation", operation), attribute.String("capability", capability), attribute.String("result", result)}
	if m.pipelineName != "" {
		attrs = append(attrs, attribute.String("pipeline.name", m.pipelineName))
	}
	created := metric.WithAttributeSet(attribute.NewSet(attrs...))
	options, _ := m.settlementAttrs.LoadOrStore(key, created)
	if cached, valid := options.(metric.MeasurementOption); valid {
		return cached
	}
	return created
}

func (m *metrics) publicationOptions(outcome string) metric.MeasurementOption {
	if options, ok := m.publicationAttrs.Load(outcome); ok {
		if cached, valid := options.(metric.MeasurementOption); valid {
			return cached
		}
	}
	created := m.measurementOptions(attribute.String("outcome", outcome))
	options, _ := m.publicationAttrs.LoadOrStore(outcome, created)
	if cached, valid := options.(metric.MeasurementOption); valid {
		return cached
	}
	return created
}

func (m *metrics) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), m.shutdown)
	defer cancel()
	if err := m.provider.Shutdown(ctx); err != nil {
		m.logger.Error("failed to shut down telemetry metrics", "error", err)
		return err
	}
	return nil
}

type loggingExporter struct {
	sdkmetric.Exporter
	logger *slog.Logger
}

var _ Observer = (*metrics)(nil)
var _ BoundaryObserver = (*metrics)(nil)

func (e *loggingExporter) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	err := e.Exporter.Export(ctx, data)
	if err != nil {
		e.logger.Error("failed to export telemetry metrics", "error", err)
	}
	return err
}

func (m *metrics) AfterReplyOutcome(outcome string) {
	m.afterReplyOutcomes.Add(context.Background(), 1, m.measurementOptions(attribute.String("outcome", normalizeAfterReplyOutcome(outcome))))
}
func (m *metrics) AfterReplyQueueDepth(delta int64) {
	if option := m.measurementOptions(); option != nil {
		m.afterReplyDepth.Add(context.Background(), delta, option)
		return
	}
	m.afterReplyDepth.Add(context.Background(), delta)
}
func (m *metrics) OnFailureOutcome(outcome string) {
	m.onFailureOutcomes.Add(context.Background(), 1, m.measurementOptions(attribute.String("outcome", normalizeOnFailureOutcome(outcome))))
}

func (m *metrics) DeduplicationOutcome(outcome string) {
	m.dedupOutcomes.Add(context.Background(), 1, m.measurementOptions(attribute.String("outcome", normalizeDeduplicationOutcome(outcome))))
}

func normalizeEventEmitOutcome(outcome string) string {
	if outcome == EventEmitStored {
		return outcome
	}
	return EventEmitFailed
}
func (m *metrics) EventEmit(outcome string) {
	m.eventEmits.Add(context.Background(), 1, m.measurementOptions(attribute.String("outcome", normalizeEventEmitOutcome(outcome))))
}
func (m *metrics) RegisterBrokerStatsReader(reader func() BrokerStats) func() {
	m.brokerStatsMu.Lock()
	m.brokerStatsReader = reader
	m.brokerStatsMu.Unlock()
	return func() { m.brokerStatsMu.Lock(); m.brokerStatsReader = nil; m.brokerStatsMu.Unlock() }
}
func (m *metrics) observeBrokerStats(ctx context.Context, observer metric.Observer) error {
	m.brokerStatsMu.RLock()
	reader := m.brokerStatsReader
	m.brokerStatsMu.RUnlock()
	if reader == nil {
		return nil
	}
	stats := reader()
	for key, queue := range stats.Queues {
		pipeline, topic, ok := strings.Cut(key, "/")
		if !ok {
			continue
		}
		attrs := []attribute.KeyValue{attribute.String("pipeline", pipeline), attribute.String("topic", topic)}
		observer.ObserveInt64(m.brokerPending, int64(queue.Pending), metric.WithAttributes(attrs...))
		observer.ObserveInt64(m.brokerDelayed, int64(queue.Delayed), metric.WithAttributes(attrs...))
		observer.ObserveInt64(m.brokerDead, int64(queue.Dead), metric.WithAttributes(attrs...))
	}
	observer.ObserveInt64(m.brokerCommitErrors, counterValue(stats.CommitErrors))
	observer.ObserveInt64(m.brokerCheckpointFailures, counterValue(stats.CheckpointFailures))
	return nil
}

func counterValue(value uint64) int64 {
	return int64(min(value, math.MaxInt64)) // #nosec G115 -- bounded to MaxInt64
}

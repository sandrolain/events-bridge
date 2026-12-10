package bridge

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	metricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"
)

const (
	pipelineBenchmarkBatchSize    = 16
	pipelineObservationSampleSize = 256
)

type pipelineBenchmarkSource struct {
	messages       []*message.RunnerMessage
	observation    *pipelineObservation
	bufferFull     chan struct{}
	bufferFullOnce sync.Once
}

func (s *pipelineBenchmarkSource) Produce(_ context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	messages := s.messages
	out := make(chan *message.RunnerMessage, buffer)
	go func() {
		defer close(out)
		for _, msg := range messages {
			if tracked, ok := msg.GetOriginal().(*pipelineBenchmarkMessage); ok {
				tracked.begin()
			}
			out <- msg
			if s.observation != nil {
				s.observation.recordSourceBuffer(len(out))
			}
			if s.bufferFull != nil && cap(out) > 0 && len(out) == cap(out) {
				s.bufferFullOnce.Do(func() { close(s.bufferFull) })
			}
		}
	}()
	return out, nil
}

func (*pipelineBenchmarkSource) Close() error {
	return nil
}

type pipelineBenchmarkMessage struct {
	*testutil.Adapter
	ackDelay    time.Duration
	observation *pipelineObservation
	startedAt   time.Time
}

func (m *pipelineBenchmarkMessage) begin() {
	if m.observation != nil && m.observation.collectLatency {
		m.startedAt = time.Now()
		m.observation.begin()
	}
}

func (m *pipelineBenchmarkMessage) Ack(reply *message.ReplyData) error {
	var ackStartedAt time.Time
	if m.observation != nil && m.observation.collectLatency {
		ackStartedAt = time.Now()
	}
	// The separate ACK sample includes both the synthetic delay and stub call.
	if m.ackDelay > 0 {
		time.Sleep(m.ackDelay)
	}
	err := m.Adapter.Ack(reply)
	if m.observation != nil {
		var ackLatency time.Duration
		if m.observation.collectLatency {
			ackLatency = time.Since(ackStartedAt)
		}
		m.observation.record(string(m.ID), m.startedAt, ackLatency)
	}
	return err
}

type pipelineObservation struct {
	collectLatency  bool
	inFlight        atomic.Int64
	maxInFlight     atomic.Int64
	maxSourceBuffer atomic.Int64
	mu              sync.Mutex
	ackOrder        []string
	latencies       []time.Duration
	ackLatencies    []time.Duration
}

// begin counts each pre-send submission until its source ACK returns. It includes
// buffered source items and may include one message blocked on the source send.
func (o *pipelineObservation) begin() {
	current := o.inFlight.Add(1)
	updateAtomicMax(&o.maxInFlight, current)
}

func (o *pipelineObservation) recordSourceBuffer(size int) {
	updateAtomicMax(&o.maxSourceBuffer, int64(size))
}

func (o *pipelineObservation) record(id string, startedAt time.Time, ackLatency time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.ackOrder = append(o.ackOrder, id)
	if o.collectLatency {
		o.latencies = append(o.latencies, time.Since(startedAt))
		o.ackLatencies = append(o.ackLatencies, ackLatency)
		o.inFlight.Add(-1)
	}
}

// pipelineActiveRunner wraps only the observation run and counts calls inside
// Process, independently from the submitted-but-unacknowledged message proxy.
type pipelineActiveRunner struct {
	connectors.Runner
	active atomic.Int64
	max    atomic.Int64
}

func (r *pipelineActiveRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	current := r.active.Add(1)
	updateAtomicMax(&r.max, current)
	defer r.active.Add(-1)
	return r.Runner.Process(ctx, msg)
}

func updateAtomicMax(max *atomic.Int64, value int64) {
	for current := max.Load(); value > current; current = max.Load() {
		if max.CompareAndSwap(current, value) {
			return
		}
	}
}

type pipelineBenchmarkRunner struct {
	delay time.Duration
}

func (r pipelineBenchmarkRunner) Process(context.Context, *message.RunnerInput) error {
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	return nil
}

func (pipelineBenchmarkRunner) Close() error {
	return nil
}

func newPipelineBenchmarkBridge(
	source *pipelineBenchmarkSource,
	runner connectors.Runner,
	routines int,
	sourceBuffer int,
) *EventsBridge {
	cfg := &config.Config{
		Source: connectors.SourceConfig{
			Buffer: sourceBuffer,
			Reply:  true,
		},
	}
	var runnerItems []RunnerItem
	if runner != nil {
		runnerConfig := connectors.RunnerConfig{
			Type:     "synthetic-noop",
			Routines: routines,
		}
		cfg.Runners = []connectors.RunnerConfig{runnerConfig}
		runnerItems = []RunnerItem{{
			Config: runnerConfig,
			Runner: runner,
		}}
	}

	return &EventsBridge{
		cfg:     cfg,
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		source:  source,
		runners: runnerItems,
	}
}

func newPipelineBenchmarkMessages(
	payloadSize int,
	count int,
	ackDelay time.Duration,
	observation *pipelineObservation,
) []*message.RunnerMessage {
	messages := make([]*message.RunnerMessage, count)
	for i := range messages {
		payload := make([]byte, payloadSize)
		for j := range payload {
			payload[j] = byte((i + j) % 251)
		}
		adapter := testutil.NewAdapter(payload, nil)
		adapter.ID = []byte(strconv.Itoa(i))
		messages[i] = message.NewRunnerMessage(&pipelineBenchmarkMessage{
			Adapter:     adapter,
			ackDelay:    ackDelay,
			observation: observation,
		})
	}
	return messages
}

func assertPipelineAckCount(tb testing.TB, messages []*message.RunnerMessage, want int) {
	tb.Helper()
	for i, msg := range messages {
		sourceMessage, ok := msg.GetOriginal().(*pipelineBenchmarkMessage)
		if !ok {
			tb.Fatalf("message %d has source type %T, want *pipelineBenchmarkMessage", i, msg.GetOriginal())
		}
		if sourceMessage.AckCalls != want {
			tb.Errorf("message %d ACK count = %d, want %d", i, sourceMessage.AckCalls, want)
		}
	}
}

// BenchmarkEventsBridgePipeline covers only synthetic in-memory cases; no case
// represents production traffic. Each benchmark op is a 16-message batch, and
// the separate latency observation uses 256 messages. MB/s is nominal payload
// throughput; ACK replies pass the payload slice without serializing or copying
// it. Payload and message fixtures are preallocated outside the timed loop, so
// allocation metrics cover bridge processing rather than fixture construction.
func BenchmarkEventsBridgePipeline(b *testing.B) {
	payloadSizes := []int{256, 4 * 1024, 64 * 1024}
	runnerCases := []struct {
		name     string
		routines []int
	}{
		{name: "none", routines: []int{0}},
		{name: "noop", routines: []int{1, 4}},
	}
	ackDelays := []time.Duration{0, time.Millisecond}

	for _, payloadSize := range payloadSizes {
		for _, runnerCase := range runnerCases {
			for _, routines := range runnerCase.routines {
				for _, ackDelay := range ackDelays {
					runnerName := runnerCase.name
					routineCount := routines
					delay := ackDelay
					size := payloadSize
					routinesLabel := strconv.Itoa(routineCount)
					if runnerName == "none" {
						routinesLabel = "na"
					}
					name := fmt.Sprintf(
						"synthetic/payload=%dB/runner=%s/routines=%s/ack-delay=%s/messages=%d/latency-samples=%d",
						size,
						runnerName,
						routinesLabel,
						delay,
						pipelineBenchmarkBatchSize,
						pipelineObservationSampleSize,
					)
					for _, metricsEnabled := range []bool{false, true} {
						metricsLabel := "disabled"
						if metricsEnabled {
							metricsLabel = "enabled"
						}
						b.Run(name+"/otel="+metricsLabel, func(b *testing.B) {
							runPipelineBenchmark(b, size, runnerName, routineCount, delay, metricsEnabled, 0, 0)
						})
					}
				}
			}
		}
	}
}

func BenchmarkEventsBridgeInFlightBounds(b *testing.B) {
	for _, sourceBuffer := range []int{0, 4} {
		for _, routines := range []int{1, 4} {
			for _, runnerDelay := range []time.Duration{0, 5 * time.Millisecond} {
				for _, ackDelay := range []time.Duration{0, time.Millisecond} {
					name := fmt.Sprintf(
						"synthetic/payload=4096B/source-buffer=%d/routines=%d/runner-delay=%s/ack-delay=%s",
						sourceBuffer, routines, runnerDelay, ackDelay,
					)
					b.Run(name, func(b *testing.B) {
						runPipelineBenchmark(b, 4*1024, "noop", routines, ackDelay, false, sourceBuffer, runnerDelay)
					})
				}
			}
		}
	}
}

func runPipelineBenchmark(
	b *testing.B,
	payloadSize int,
	runnerName string,
	routines int,
	ackDelay time.Duration,
	metricsEnabled bool,
	sourceBuffer int,
	runnerDelay time.Duration,
) {
	source := &pipelineBenchmarkSource{}
	var runner connectors.Runner
	if runnerName == "noop" {
		runner = pipelineBenchmarkRunner{delay: runnerDelay}
	}
	bridge := newPipelineBenchmarkBridge(source, runner, routines, sourceBuffer)
	var metricsServer *httptest.Server
	var metricsShutdown func() error
	if metricsEnabled {
		metricsServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-protobuf")
			response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write(response)
		}))
		observer, shutdown, err := telemetry.NewMetrics(telemetry.MetricsConfig{
			Enabled: true, Endpoint: metricsServer.URL + "/v1/metrics",
			ExportInterval: "1h", ExportTimeout: "5s", ShutdownTimeout: "5s",
		}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			metricsServer.Close()
			b.Fatal(err)
		}
		bridge.metrics = observer
		metricsShutdown = shutdown
	}

	messages := newPipelineBenchmarkMessages(
		payloadSize,
		pipelineBenchmarkBatchSize,
		ackDelay,
		nil,
	)
	source.messages = messages
	b.ReportAllocs()
	b.SetBytes(int64(payloadSize * pipelineBenchmarkBatchSize))
	b.ResetTimer()

	var totalRunTime time.Duration
	for i := 0; i < b.N; i++ {
		startedAt := time.Now()
		if err := bridge.Run(context.Background()); err != nil {
			b.Fatalf("bridge.Run() error = %v", err)
		}
		totalRunTime += time.Since(startedAt)
	}
	b.StopTimer()
	assertPipelineAckCount(b, messages, b.N)
	if metricsShutdown != nil {
		if err := metricsShutdown(); err != nil {
			b.Errorf("shutdown benchmark metrics: %v", err)
		}
		metricsServer.Close()
	}

	if totalRunTime > 0 {
		b.ReportMetric(
			float64(pipelineBenchmarkBatchSize*b.N)/totalRunTime.Seconds(),
			"msg/s",
		)
	}
	// Latency and in-flight metrics come from a separate instrumented run so
	// per-message clocks, active-call atomics, and sample collection do not affect
	// throughput.
	observation := &pipelineObservation{collectLatency: true}
	source.observation = observation
	observedMessages := newPipelineBenchmarkMessages(
		payloadSize,
		pipelineObservationSampleSize,
		ackDelay,
		observation,
	)
	source.messages = observedMessages
	var activeRunner *pipelineActiveRunner
	var observedRunner connectors.Runner
	if runnerName == "noop" {
		activeRunner = &pipelineActiveRunner{Runner: pipelineBenchmarkRunner{delay: runnerDelay}}
		observedRunner = activeRunner
	}
	observedBridge := newPipelineBenchmarkBridge(source, observedRunner, routines, sourceBuffer)
	if err := observedBridge.Run(context.Background()); err != nil {
		b.Fatalf("instrumented bridge.Run() error = %v", err)
	}
	assertPipelineAckCount(b, observedMessages, 1)
	if len(observation.latencies) != pipelineObservationSampleSize {
		b.Fatalf(
			"observed %d message latencies, want %d",
			len(observation.latencies),
			pipelineObservationSampleSize,
		)
	}
	if len(observation.ackLatencies) != pipelineObservationSampleSize {
		b.Fatalf(
			"observed %d ACK latencies, want %d",
			len(observation.ackLatencies),
			pipelineObservationSampleSize,
		)
	}
	sort.Slice(observation.latencies, func(i, j int) bool {
		return observation.latencies[i] < observation.latencies[j]
	})
	sort.Slice(observation.ackLatencies, func(i, j int) bool {
		return observation.ackLatencies[i] < observation.ackLatencies[j]
	})
	b.ReportMetric(float64(latencyQuantile(observation.latencies, 0.50)), "p50-ns/msg")
	b.ReportMetric(float64(latencyQuantile(observation.latencies, 0.95)), "p95-ns/msg")
	b.ReportMetric(float64(latencyQuantile(observation.latencies, 0.99)), "p99-ns/msg")
	b.ReportMetric(float64(latencyQuantile(observation.ackLatencies, 0.50)), "ack-p50-ns")
	b.ReportMetric(float64(latencyQuantile(observation.ackLatencies, 0.95)), "ack-p95-ns")
	b.ReportMetric(float64(latencyQuantile(observation.ackLatencies, 0.99)), "ack-p99-ns")
	b.ReportMetric(float64(observation.maxInFlight.Load()), "unacked-max-msg")
	b.ReportMetric(float64(observation.maxSourceBuffer.Load()), "source-buffer-max-msg")
	if activeRunner != nil {
		b.ReportMetric(float64(activeRunner.max.Load()), "active-runner-max-calls")
	} else {
		b.ReportMetric(0, "active-runner-max-calls")
	}
}

func latencyQuantile(samples []time.Duration, quantile float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	index := int(math.Ceil(float64(len(samples))*quantile)) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(samples) {
		index = len(samples) - 1
	}
	return samples[index]
}

type orderingGateRunner struct {
	firstStarted  chan struct{}
	laterFinished chan struct{}
	firstWaited   bool
}

func (r *orderingGateRunner) Process(_ context.Context, msg *message.RunnerInput) error {
	switch string(msg.GetID()) {
	case "0":
		close(r.firstStarted)
		select {
		case <-r.laterFinished:
			r.firstWaited = true
			return nil
		case <-time.After(5 * time.Second):
			return fmt.Errorf("later message did not finish before the first message")
		}
	case "1":
		<-r.firstStarted
		close(r.laterFinished)
	}
	return nil
}

func (r *orderingGateRunner) Close() error {
	return nil
}

func TestEventsBridgePipelinePreservesOutputOrderAndAckCount(t *testing.T) {
	const messageCount = 3
	source := &pipelineBenchmarkSource{}
	observation := &pipelineObservation{}
	messages := newPipelineBenchmarkMessages(256, messageCount, 0, observation)
	source.messages = messages
	source.observation = observation
	runner := &orderingGateRunner{
		firstStarted:  make(chan struct{}),
		laterFinished: make(chan struct{}),
	}
	bridge := newPipelineBenchmarkBridge(source, runner, 4, 2)

	if err := bridge.Run(context.Background()); err != nil {
		t.Fatalf("bridge.Run() error = %v", err)
	}
	if !runner.firstWaited {
		t.Fatal("the first message did not wait for a later message to finish")
	}
	assertPipelineAckCount(t, messages, 1)

	wantOrder := []string{"0", "1", "2"}
	if len(observation.ackOrder) != len(wantOrder) {
		t.Fatalf("ACK order = %v, want %v", observation.ackOrder, wantOrder)
	}
	for i, want := range wantOrder {
		if observation.ackOrder[i] != want {
			t.Errorf("ACK order = %v, want %v", observation.ackOrder, wantOrder)
			break
		}
	}
}

func TestPipelineBenchmarkSourceHonorsRequestedBuffer(t *testing.T) {
	const buffer = 4
	source := &pipelineBenchmarkSource{
		messages: newPipelineBenchmarkMessages(256, 1, 0, nil),
	}
	stream, err := source.Produce(context.Background(), buffer)
	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}
	if got := cap(stream); got != buffer {
		t.Fatalf("source channel capacity = %d, want %d", got, buffer)
	}
	if _, ok := <-stream; !ok {
		t.Fatal("source stream closed without its message")
	}
}

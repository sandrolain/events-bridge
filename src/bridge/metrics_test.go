package bridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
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

type recordingObserver struct {
	calls           []int
	inFlight        []int64
	outcomes        []recordedRunnerOutcome
	durations       []string
	settlements     []recordedSettlement
	shutdownTimeout time.Duration
}

type recordedRunnerOutcome struct {
	index   int
	typeVal string
	value   string
}

type recordedSettlement struct {
	sourceType string
	operation  string
	capability string
	result     string
}

type metricsTestSource struct{ msg *message.RunnerMessage }

func (s metricsTestSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	out := make(chan *message.RunnerMessage, 1)
	out <- s.msg
	close(out)
	return out, nil
}
func (metricsTestSource) Close() error { return nil }

type queuedOnCloseSource struct {
	messages  chan *message.RunnerMessage
	produced  chan struct{}
	queued    *message.RunnerMessage
	closeOnce sync.Once
}

func (s *queuedOnCloseSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	close(s.produced)
	return s.messages, nil
}

func (s *queuedOnCloseSource) Close() error {
	s.closeOnce.Do(func() {
		s.messages <- s.queued
		close(s.messages)
	})
	return nil
}

type openChannelSource struct {
	messages chan *message.RunnerMessage
	produced chan struct{}
}

func (s *openChannelSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	close(s.produced)
	return s.messages, nil
}

func (*openChannelSource) Close() error { return nil }

func (*recordingObserver) Enabled() bool { return true }
func (o *recordingObserver) ShutdownTimeout() time.Duration {
	if o.shutdownTimeout > 0 {
		return o.shutdownTimeout
	}
	return time.Second
}
func (o *recordingObserver) RunnerCall(index int, _ string, _ time.Duration) {
	o.calls = append(o.calls, index)
}
func (o *recordingObserver) RunnerInFlight(_ int, _ string, delta int64) {
	o.inFlight = append(o.inFlight, delta)
}
func (o *recordingObserver) RunnerOutcome(index int, runnerType, outcome string) {
	o.outcomes = append(o.outcomes, recordedRunnerOutcome{index, runnerType, outcome})
}
func (o *recordingObserver) PipelineDuration(outcome string, _ time.Duration) {
	o.durations = append(o.durations, outcome)
}
func (o *recordingObserver) Settlement(sourceType, operation, capability, result string) {
	o.settlements = append(o.settlements, recordedSettlement{sourceType, operation, capability, result})
}

var _ telemetry.Observer = (*recordingObserver)(nil)

type concurrentObserver struct {
	active atomic.Int64
	max    atomic.Int64
	calls  atomic.Int64
}

func (*concurrentObserver) Enabled() bool                           { return true }
func (*concurrentObserver) ShutdownTimeout() time.Duration          { return time.Second }
func (o *concurrentObserver) RunnerCall(int, string, time.Duration) { o.calls.Add(1) }
func (o *concurrentObserver) RunnerInFlight(_ int, _ string, delta int64) {
	active := o.active.Add(delta)
	for max := o.max.Load(); active > max; max = o.max.Load() {
		if o.max.CompareAndSwap(max, active) {
			break
		}
	}
}
func (*concurrentObserver) RunnerOutcome(int, string, string)         {}
func (*concurrentObserver) PipelineDuration(string, time.Duration)    {}
func (*concurrentObserver) Settlement(string, string, string, string) {}

var _ telemetry.Observer = (*concurrentObserver)(nil)

func TestCloseShutsMetricsDown(t *testing.T) {
	called := 0
	bridge := &EventsBridge{metricsShutdown: func() error {
		called++
		return nil
	}}
	for range 2 {
		if err := bridge.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	}
	if called != 1 {
		t.Fatalf("metrics shutdown calls = %d; want exactly one", called)
	}
}

func TestCloseDrainsAfterSourceCloseBeforeMetricsShutdown(t *testing.T) {
	observer := &recordingObserver{}
	adapter := testutil.NewAdapter([]byte("queued event"), nil)
	msg := message.NewRunnerMessage(adapter)
	source := &queuedOnCloseSource{
		messages: make(chan *message.RunnerMessage, 1),
		produced: make(chan struct{}),
		queued:   msg,
	}
	shutdownCalls := 0
	bridge := &EventsBridge{
		cfg:     &config.Config{Source: connectors.SourceConfig{Type: "test"}, Workspace: &config.WorkspaceConfig{TempDir: "../../context/tmp"}},
		logger:  newTestLogger(),
		source:  source,
		metrics: observer,
		metricsShutdown: func() error {
			shutdownCalls++
			if len(observer.settlements) != 1 {
				t.Errorf("provider shutdown observed %d drain settlements; want 1", len(observer.settlements))
			}
			return nil
		},
	}
	if err := bridge.ensureNeutralWorkspace(context.Background(), msg); err != nil {
		t.Fatalf("ensureNeutralWorkspace() error = %v", err)
	}
	workspaceDir := msg.GetWorkspace().Dir()
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- bridge.Run(ctx) }()
	<-source.produced
	cancel()
	select {
	case <-runDone: // Run closes the consumer side only after starting the drain goroutine.
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after cancellation")
	}
	if err := bridge.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if shutdownCalls != 1 {
		t.Fatalf("metrics shutdown calls = %d; want 1", shutdownCalls)
	}
	if len(observer.settlements) != 1 {
		t.Fatalf("drained settlements = %+v; want one", observer.settlements)
	}
	if got := observer.settlements[0]; got.operation != string(settlementNone) || got.result != settlementNotAttempted {
		t.Fatalf("drained settlement = %+v; want none/not_attempted", got)
	}
	if len(observer.durations) != 0 {
		t.Fatalf("drained pipeline durations = %v; want none", observer.durations)
	}
	if adapter.AckCalls != 0 || adapter.NakCalls != 0 {
		t.Fatalf("drained event ACK=%d NAK=%d; want neither", adapter.AckCalls, adapter.NakCalls)
	}
	if _, err := os.Stat(workspaceDir); !os.IsNotExist(err) {
		t.Fatalf("drained message workspace stat error = %v; want directory removed", err)
	}
}

func TestCloseContinuesAfterSourceDrainTimeout(t *testing.T) {
	observer := &recordingObserver{shutdownTimeout: 15 * time.Millisecond}
	source := &openChannelSource{messages: make(chan *message.RunnerMessage), produced: make(chan struct{})}
	shutdown := make(chan struct{})
	bridge := &EventsBridge{
		cfg:     &config.Config{Source: connectors.SourceConfig{Type: "test"}},
		logger:  newTestLogger(),
		source:  source,
		metrics: observer,
		metricsShutdown: func() error {
			close(shutdown)
			return nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- bridge.Run(ctx) }()
	<-source.produced
	cancel()
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after cancellation")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- bridge.Close() }()
	select {
	case <-shutdown:
	case <-time.After(time.Second):
		t.Fatal("metrics provider shutdown did not continue after drain timeout")
	}
	select {
	case err := <-closeDone:
		if err == nil || !strings.Contains(err.Error(), "source message drain did not complete") {
			t.Fatalf("Close() error = %v; want visible source drain timeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close() did not return after the bounded drain timeout")
	}
}

func TestNewEventsBridgeShutsMetricsDownWhenStartupFails(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		response, err := proto.Marshal(&metricsv1.ExportMetricsServiceResponse{})
		if err != nil {
			t.Errorf("encode OTLP response: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(response)
	}))
	defer server.Close()

	cfg := newTestConfig()
	cfg.Runners[0].IfExpr = "invalid("
	cfg.Telemetry.Metrics = telemetry.MetricsConfig{
		Enabled:         true,
		Endpoint:        server.URL + "/v1/metrics",
		ExportInterval:  "1h",
		ExportTimeout:   "1s",
		ShutdownTimeout: "1s",
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bridge, err := NewEventsBridge(cfg, logger)
	if err == nil || bridge != nil {
		t.Fatalf("NewEventsBridge() = %v, %v; want startup error and nil bridge", bridge, err)
	}
	if got := requests.Load(); got == 0 {
		t.Fatal("startup rollback did not flush and shut down the metrics provider")
	}
}

func TestProcessRunnerMessageRecordsIndexedCallsAndOutcomes(t *testing.T) {
	observer := &recordingObserver{}
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger(), metrics: observer}
	runner := pipelineTestRunner{process: func(*message.RunnerInput) error { return nil }}

	for index := 0; index < 2; index++ {
		msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))
		got, keep, err := bridge.processRunnerMessage(context.Background(), msg, index, runner, connectors.RunnerConfig{Type: "same-runner"}, nil, nil)
		if err != nil || !keep || got != msg {
			t.Fatalf("processRunnerMessage(%d) = %v, %v, %v", index, got, keep, err)
		}
	}
	if len(observer.calls) != 2 || observer.calls[0] != 0 || observer.calls[1] != 1 {
		t.Fatalf("runner call indices = %v; want [0 1]", observer.calls)
	}
	if len(observer.inFlight) != 4 || observer.inFlight[0] != 1 || observer.inFlight[1] != -1 || observer.inFlight[2] != 1 || observer.inFlight[3] != -1 {
		t.Fatalf("in-flight deltas = %v; want [1 -1 1 -1]", observer.inFlight)
	}
	if len(observer.outcomes) != 2 || observer.outcomes[0].index != 0 || observer.outcomes[1].index != 1 || observer.outcomes[0].value != string(runnerSucceeded) || observer.outcomes[1].value != string(runnerSucceeded) {
		t.Fatalf("runner outcomes = %+v; want successful outcomes for indices 0 and 1", observer.outcomes)
	}
}

func TestProcessRunnerMessageBalancesCallMetricsOnError(t *testing.T) {
	observer := &recordingObserver{}
	bridge := &EventsBridge{cfg: &config.Config{Source: connectors.SourceConfig{Type: "http"}}, logger: newTestLogger(), metrics: observer}
	wantErr := errors.New("runner failed")
	runner := pipelineTestRunner{process: func(*message.RunnerInput) error { return wantErr }}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))

	got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 4, runner, connectors.RunnerConfig{Type: "test-runner"}, nil, nil)
	if err != nil || keep || got != nil {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want nil, false, nil", got, keep, err)
	}
	if len(observer.calls) != 1 || observer.calls[0] != 4 {
		t.Fatalf("runner calls = %v; want [4]", observer.calls)
	}
	if len(observer.inFlight) != 2 || observer.inFlight[0] != 1 || observer.inFlight[1] != -1 {
		t.Fatalf("in-flight deltas = %v; want [1 -1]", observer.inFlight)
	}
	if len(observer.outcomes) != 1 || observer.outcomes[0].value != string(runnerFailed) {
		t.Fatalf("runner outcomes = %+v; want one failed outcome", observer.outcomes)
	}
	if len(observer.settlements) != 1 || observer.settlements[0].operation != string(settlementNak) || observer.settlements[0].result != settlementSucceeded {
		t.Fatalf("settlement outcomes = %+v; want successful NAK", observer.settlements)
	}
}

func TestProcessRunnerMessageCancellationRecordsTerminalMetrics(t *testing.T) {
	observer := &recordingObserver{}
	bridge := &EventsBridge{cfg: &config.Config{Source: connectors.SourceConfig{Type: "http"}}, logger: newTestLogger(), metrics: observer}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))
	bridge.pipelineStarted.Store(msg, time.Now().Add(-time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	got, keep, err := bridge.processRunnerMessage(ctx, msg, 1, pipelineTestRunner{process: func(*message.RunnerInput) error {
		t.Fatal("cancelled stage unexpectedly called Process")
		return nil
	}}, connectors.RunnerConfig{Type: "http"}, nil, nil)
	if err != nil || keep || got != nil {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want nil, false, nil", got, keep, err)
	}
	if len(observer.outcomes) != 1 || observer.outcomes[0].value != string(runnerCancelled) {
		t.Fatalf("runner outcomes = %+v; want cancelled", observer.outcomes)
	}
	if len(observer.durations) != 1 || observer.durations[0] != string(pipelineCancelled) {
		t.Fatalf("pipeline durations = %v; want one cancelled duration", observer.durations)
	}
	if len(observer.settlements) != 1 || observer.settlements[0].operation != string(settlementNak) || observer.settlements[0].result != settlementSucceeded {
		t.Fatalf("settlement outcomes = %+v; want successful NAK", observer.settlements)
	}
}

func TestSettlementMetricsSeparateTerminalDurationFromUnadmittedEvents(t *testing.T) {
	observer := &recordingObserver{}
	bridge := &EventsBridge{cfg: &config.Config{Source: connectors.SourceConfig{Type: "nats"}}, logger: newTestLogger(), metrics: observer}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))
	bridge.pipelineStarted.Store(msg, time.Now().Add(-time.Millisecond))
	bridge.recordSettlementOutcome(msg, pipelineCompleted, settlementAck, false, settlementSucceeded, nil, nil, nil)
	if len(observer.durations) != 1 || observer.durations[0] != string(pipelineCompleted) {
		t.Fatalf("pipeline durations = %v; want one completed duration", observer.durations)
	}

	unadmitted := message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))
	bridge.pipelineStarted.Store(unadmitted, time.Now())
	bridge.recordUnsettledOutcome(unadmitted, pipelineCancelledBeforeAdmission)
	if len(observer.durations) != 1 {
		t.Fatalf("pipeline durations after unadmitted event = %v; want no additional duration", observer.durations)
	}
	if got := observer.settlements[len(observer.settlements)-1]; got.operation != string(settlementNone) || got.result != settlementNotAttempted {
		t.Fatalf("unadmitted settlement = %+v; want none/not_attempted", got)
	}
	if _, ok := bridge.pipelineStarted.Load(unadmitted); ok {
		t.Fatal("unadmitted message retained its timing state")
	}
}

func TestSettlementMetricsPreserveFailedACKAndNAKResults(t *testing.T) {
	observer := &recordingObserver{}
	bridge := &EventsBridge{cfg: &config.Config{Source: connectors.SourceConfig{Type: "http"}}, logger: newTestLogger(), metrics: observer}
	ackAdapter := testutil.NewAdapter([]byte("event"), nil)
	ackAdapter.AckErr = errors.New("ack failed")
	bridge.handleSuccessOutcome(message.NewRunnerMessage(ackAdapter), pipelineCompleted, false, "complete")
	if ackAdapter.AckCalls != 1 || ackAdapter.NakCalls != 0 {
		t.Fatalf("failed ACK led to ACK=%d NAK=%d; want one ACK and no follow-up NAK", ackAdapter.AckCalls, ackAdapter.NakCalls)
	}
	if got := observer.settlements[0]; got.operation != string(settlementAck) || got.result != settlementFailed {
		t.Fatalf("ACK settlement metric = %+v; want ack/failed", got)
	}

	nakAdapter := testutil.NewAdapter([]byte("event"), nil)
	nakAdapter.NakErr = errors.New("nak failed")
	bridge.handleErrorOutcome(message.NewRunnerMessage(nakAdapter), errors.New("processing failed"), pipelineFailed, "failed")
	if nakAdapter.NakCalls != 1 || nakAdapter.AckCalls != 0 {
		t.Fatalf("failed NAK led to NAK=%d ACK=%d; want one NAK and no ACK", nakAdapter.NakCalls, nakAdapter.AckCalls)
	}
	if len(observer.settlements) != 2 {
		t.Fatalf("settlement metric count = %d; want 2", len(observer.settlements))
	}
	if got := observer.settlements[1]; got.operation != string(settlementNak) || got.result != settlementFailed {
		t.Fatalf("NAK settlement metric = %+v; want nak/failed", got)
	}
}

func TestRunRecordsTerminalMetricsWithoutConfiguredRunners(t *testing.T) {
	observer := &recordingObserver{}
	adapter := testutil.NewAdapter([]byte("event"), nil)
	msg := message.NewRunnerMessage(adapter)
	bridge := &EventsBridge{
		cfg:     &config.Config{Source: connectors.SourceConfig{Type: "http"}},
		logger:  newTestLogger(),
		source:  metricsTestSource{msg: msg},
		metrics: observer,
	}
	if err := bridge.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if adapter.AckCalls != 1 {
		t.Fatalf("ACK calls = %d; want 1", adapter.AckCalls)
	}
	if len(observer.durations) != 1 || observer.durations[0] != string(pipelineCompleted) {
		t.Fatalf("pipeline durations = %v; want one completed duration", observer.durations)
	}
	if len(observer.settlements) != 1 || observer.settlements[0].operation != string(settlementAck) || observer.settlements[0].result != settlementSucceeded {
		t.Fatalf("settlement outcomes = %+v; want successful ACK", observer.settlements)
	}
}

func TestCallRunnerBalancesConcurrentAndCancelledCalls(t *testing.T) {
	observer := &concurrentObserver{}
	bridge := &EventsBridge{logger: newTestLogger(), metrics: observer}
	const concurrency = 8
	started := make(chan struct{}, concurrency)
	release := make(chan struct{})
	runner := pipelineTestRunner{process: func(*message.RunnerInput) error {
		started <- struct{}{}
		<-release
		return nil
	}}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	var workers sync.WaitGroup
	for index := range concurrency {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			if err := bridge.callRunner(context.Background(), msg, index, "shared-type", runner); err != nil {
				t.Errorf("callRunner() error = %v", err)
			}
		}(index)
	}
	for range concurrency {
		<-started
	}
	close(release)
	workers.Wait()
	if got := observer.active.Load(); got != 0 {
		t.Fatalf("in-flight after concurrent calls = %d; want 0", got)
	}
	if got := observer.max.Load(); got != concurrency {
		t.Fatalf("maximum in-flight = %d; want %d", got, concurrency)
	}
	if got := observer.calls.Load(); got != concurrency {
		t.Fatalf("runner calls = %d; want %d", got, concurrency)
	}

	cancelledObserver := &recordingObserver{}
	cancelledBridge := &EventsBridge{logger: newTestLogger(), metrics: cancelledObserver}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelRunner := pipelineTestRunner{process: func(*message.RunnerInput) error { return ctx.Err() }}
	if err := cancelledBridge.callRunner(ctx, msg, 3, "shared-type", cancelRunner); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled call error = %v; want context.Canceled", err)
	}
	if len(cancelledObserver.inFlight) != 2 || cancelledObserver.inFlight[0] != 1 || cancelledObserver.inFlight[1] != -1 {
		t.Fatalf("cancelled in-flight deltas = %v; want [1 -1]", cancelledObserver.inFlight)
	}
}

package bridge

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/sandrolain/events-bridge/src/common/limits"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

// deliveryRunner records what it receives and fails according to process.
type deliveryRunner struct {
	process         func(ctx context.Context, input *message.RunnerInput) error
	workspaceNeeded bool
	calls           atomic.Int32
	mu              sync.Mutex
	inputs          []deliveryInput
	active, maxSeen int
	closeCount      atomic.Int32
	delay           time.Duration
}

type deliveryInput struct {
	data         []byte
	metadata     map[string]string
	hasWorkspace bool
	workspaceDir string
	hasRequest   bool
	hasResponse  bool
}

func (r *deliveryRunner) RequiresWorkspace() bool { return r.workspaceNeeded }

func (r *deliveryRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	r.calls.Add(1)
	r.mu.Lock()
	r.active++
	r.maxSeen = max(r.maxSeen, r.active)
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.active--
		r.mu.Unlock()
	}()
	data, _ := input.GetData()
	metadata, _ := input.GetMetadata()
	entry := deliveryInput{
		data:        data,
		metadata:    metadata,
		hasRequest:  input.GetHTTPRequest() != nil,
		hasResponse: input.GetResponse() != nil,
	}
	if w := input.GetWorkspace(); w != nil {
		entry.hasWorkspace = true
		entry.workspaceDir = w.Dir()
	}
	r.mu.Lock()
	r.inputs = append(r.inputs, entry)
	r.mu.Unlock()
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	if r.process == nil {
		return nil
	}
	return r.process(ctx, input)
}

func (r *deliveryRunner) Close() error { r.closeCount.Add(1); return nil }

func (r *deliveryRunner) lastInput(t *testing.T) deliveryInput {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.inputs, "destination was not called")
	return r.inputs[len(r.inputs)-1]
}

func failWith(err error) func(context.Context, *message.RunnerInput) error {
	return func(context.Context, *message.RunnerInput) error { return err }
}

// outcomeRecorder is a telemetry observer that records failure destination outcomes.
type outcomeRecorder struct {
	telemetry.Observer
	mu       sync.Mutex
	outcomes []string
}

func (r *outcomeRecorder) OnFailureOutcome(outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outcomes = append(r.outcomes, outcome)
}

func (r *outcomeRecorder) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.outcomes...)
}

// onFailureFixture is one main runner feeding a single source message, with destinations.
type onFailureFixture struct {
	bridge  *EventsBridge
	source  *testutil.Adapter
	msg     *message.RunnerMessage
	main    *deliveryRunner
	dest    *deliveryRunner
	logs    *bytes.Buffer
	counter *outcomeRecorder
}

func newOnFailureFixture(t *testing.T, caps *connectors.SettlementCapabilities, mainRunner *deliveryRunner, dest *deliveryRunner) *onFailureFixture {
	t.Helper()
	source := testutil.NewAdapter([]byte("original"), map[string]string{"kind": "a"})
	logger, output := newCapturingTestLogger()
	counter := &outcomeRecorder{Observer: telemetry.NoopObserver()}
	b := &EventsBridge{
		cfg:              &config.Config{Source: connectors.SourceConfig{Type: "test-source"}},
		logger:           logger,
		metrics:          counter,
		runners:          []RunnerItem{{Runner: mainRunner, Config: connectors.RunnerConfig{Type: "main"}}},
		onFailureRunners: []RunnerItem{{Runner: dest, Config: connectors.RunnerConfig{Type: "dest"}}},
	}
	if caps != nil {
		b.settlementCapabilities = *caps
		b.settlementCapabilitiesKnown = true
	}
	return &onFailureFixture{bridge: b, source: source, msg: message.NewRunnerMessage(source), main: mainRunner, dest: dest, logs: output, counter: counter}
}

var (
	ackNakCaps   = &connectors.SettlementCapabilities{Ack: true, Nak: true}
	replyNakCaps = &connectors.SettlementCapabilities{Ack: true, Nak: true, Reply: true}
)

func TestOnFailureBehaviourTable(t *testing.T) {
	boom := errors.New("boom")
	down := errors.New("destination down")
	for _, tc := range []struct {
		name       string
		caps       *connectors.SettlementCapabilities
		mainErr    error
		destErr    error
		cancelMain bool
		msgCancel  bool
		wantDest   int32
		wantAck    int
		wantNak    int
		wantCount  []string
		wantPipe   string
	}{
		{name: "destination succeeds, source without reply", caps: ackNakCaps, mainErr: boom, wantDest: 1, wantAck: 1, wantCount: []string{"delivered"}},
		{name: "destination fails", caps: ackNakCaps, mainErr: boom, destErr: down, wantDest: 1, wantNak: 1, wantCount: []string{"failed"}},
		{name: "reply source, destination succeeds", caps: replyNakCaps, mainErr: boom, wantDest: 1, wantNak: 1, wantCount: []string{"delivered"}},
		{name: "reply source, destination fails", caps: replyNakCaps, mainErr: boom, destErr: down, wantDest: 1, wantNak: 1, wantCount: []string{"failed"}},
		{name: "unknown capabilities, destination succeeds", caps: nil, mainErr: boom, wantDest: 1, wantNak: 1, wantCount: []string{"delivered"}},
		{name: "pipeline cancelled while runner runs", caps: ackNakCaps, mainErr: context.Canceled, cancelMain: true, wantNak: 1, wantPipe: "cancelled"},
		{name: "message context cancelled", caps: ackNakCaps, mainErr: boom, msgCancel: true, wantNak: 1, wantPipe: "failed"},
		{name: "runner deadline with live contexts is eligible", caps: ackNakCaps, mainErr: context.DeadlineExceeded, wantDest: 1, wantAck: 1, wantCount: []string{"delivered"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			mainRunner := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
				if tc.cancelMain {
					cancel()
				}
				return tc.mainErr
			}}
			dest := &deliveryRunner{process: failWith(tc.destErr)}
			f := newOnFailureFixture(t, tc.caps, mainRunner, dest)
			if tc.msgCancel {
				cancelled, cancelMsg := context.WithCancel(context.Background())
				cancelMsg()
				f.msg.SetTraceContext(cancelled)
			}
			_, keep, err := f.bridge.processRunnerMessage(ctx, f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
			require.NoError(t, err)
			require.False(t, keep)
			require.Equal(t, tc.wantDest, dest.calls.Load(), "destination calls")
			require.Equal(t, tc.wantAck, f.source.AckCalls, "ack calls")
			require.Equal(t, tc.wantNak, f.source.NakCalls, "nak calls")
			if tc.wantAck > 0 {
				require.Nil(t, f.source.AckData, "failure ACK must carry no reply")
			}
			require.Equal(t, tc.wantCount, f.counter.got())
			pipe := tc.wantPipe
			if pipe == "" {
				pipe = "failed"
			}
			require.Contains(t, f.logs.String(), "pipeline_outcome="+pipe)
		})
	}
}

func TestOnFailureIneligibleFailuresNeverReachDestination(t *testing.T) {
	t.Run("ifExpr error", func(t *testing.T) {
		mainRunner := &deliveryRunner{}
		dest := &deliveryRunner{}
		f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
		ifEval := mustEvaluator(t, `int("x") > 0`)
		_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main", IfExpr: `int("x") > 0`}, ifEval, nil)
		require.NoError(t, err)
		require.Equal(t, int32(1), dest.calls.Load(), "ifExpr failures are eligible")
		require.Equal(t, 1, f.source.AckCalls)
	})

	t.Run("filterExpr error after runner", func(t *testing.T) {
		mainRunner := &deliveryRunner{}
		dest := &deliveryRunner{}
		f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
		filterEval := mustEvaluator(t, `int("x") > 0`)
		_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, filterEval)
		require.NoError(t, err)
		require.Equal(t, int32(1), mainRunner.calls.Load())
		require.Equal(t, int32(1), dest.calls.Load(), "filterExpr failures are eligible")
		require.Equal(t, 1, f.source.AckCalls)
	})

	t.Run("workspace preparation error", func(t *testing.T) {
		mainRunner := &deliveryRunner{workspaceNeeded: true}
		dest := &deliveryRunner{}
		f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
		f.msg.AddMetadata("git.repository", "/does/not/exist")
		_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
		require.NoError(t, err)
		require.Equal(t, int32(0), mainRunner.calls.Load())
		require.Equal(t, int32(1), dest.calls.Load(), "workspace failures are eligible")
		require.Equal(t, 1, f.source.AckCalls)
	})

	t.Run("ingress rejection is answered only", func(t *testing.T) {
		mainRunner := &deliveryRunner{}
		dest := &deliveryRunner{}
		meta := make(map[string]string, limits.MaxMetadataEntries+1)
		for i := range limits.MaxMetadataEntries + 1 {
			meta["key"+strconv.Itoa(i)] = "v"
		}
		source := testutil.NewAdapter([]byte("payload"), meta)
		f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
		messages := make(chan *message.RunnerMessage, 1)
		msg := message.NewRunnerMessage(source)
		require.True(t, f.bridge.admitContextMessage(context.Background(), messages, msg))
		require.Equal(t, int32(0), dest.calls.Load())
		require.Equal(t, 1, source.NakCalls)
		require.Equal(t, 0, source.AckCalls)
		require.Empty(t, messages)
	})

	t.Run("afterReply runner failure", func(t *testing.T) {
		mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
		dest := &deliveryRunner{}
		f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
		_, _, err := f.bridge.processRunnerMessageMode(context.Background(), f.msg, 2, mainRunner, connectors.RunnerConfig{Type: "job"}, nil, nil, false)
		require.Error(t, err)
		require.Equal(t, int32(0), dest.calls.Load())
		require.Equal(t, 0, f.source.AckCalls+f.source.NakCalls)
	})

	t.Run("onError continue", func(t *testing.T) {
		mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
		dest := &deliveryRunner{}
		f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
		_, keep, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main", OnError: "continue"}, nil, nil)
		require.NoError(t, err)
		require.True(t, keep)
		require.Equal(t, int32(0), dest.calls.Load())
		require.Equal(t, 0, f.source.AckCalls+f.source.NakCalls)
	})
}

func TestOnFailureUnchangedWithoutDestination(t *testing.T) {
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, nil)
	f.bridge.onFailureRunners = nil
	_, keep, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.False(t, keep)
	require.Equal(t, 0, f.source.AckCalls)
	require.Equal(t, 1, f.source.NakCalls)
	require.Empty(t, f.counter.got())
}

func TestOnFailureDestinationsRunInOrderAndStopAtFirstFailure(t *testing.T) {
	first := &deliveryRunner{}
	second := &deliveryRunner{process: failWith(errors.New("down"))}
	third := &deliveryRunner{}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, first)
	f.bridge.onFailureRunners = []RunnerItem{
		{Runner: first, Config: connectors.RunnerConfig{Type: "first"}},
		{Runner: second, Config: connectors.RunnerConfig{Type: "second"}},
		{Runner: third, Config: connectors.RunnerConfig{Type: "third"}},
	}
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int32(1), first.calls.Load())
	require.Equal(t, int32(1), second.calls.Load())
	require.Equal(t, int32(0), third.calls.Load())
	require.Equal(t, 1, f.source.NakCalls)
}

func TestOnFailureDestinationUsesItsRetryConfig(t *testing.T) {
	attempts := atomic.Int32{}
	dest := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
		if attempts.Add(1) < 3 {
			return errors.New("flaky")
		}
		return nil
	}}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.onFailureRunners[0].Config.Retry = connectors.RunnerRetryConfig{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int32(3), dest.calls.Load())
	require.Equal(t, 1, f.source.AckCalls)
	require.Equal(t, 0, f.source.NakCalls)
}

func TestOnFailureDestinationCallsAreSerialised(t *testing.T) {
	dest := &deliveryRunner{delay: 5 * time.Millisecond}
	mainRunner := &deliveryRunner{}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	sources := make([]*testutil.Adapter, 4)
	var wg sync.WaitGroup
	for i := range sources {
		sources[i] = testutil.NewAdapter([]byte("payload"), nil)
		msg := message.NewRunnerMessage(sources[i])
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.bridge.handleRunnerErrorOutcome(context.Background(), msg, 0, "main", errors.New("boom"), "error processing message")
		}()
	}
	wg.Wait()
	require.Equal(t, 1, dest.maxSeen, "destination calls overlapped")
	for _, source := range sources {
		require.Equal(t, 1, source.AckCalls)
	}
}

func TestOnFailureWaitForDestinationStopsOnCancellation(t *testing.T) {
	dest := &deliveryRunner{}
	mainRunner := &deliveryRunner{}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	gate := f.bridge.failureDestinationGate()
	gate <- struct{}{}
	defer func() { <-gate }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.bridge.handleRunnerErrorOutcome(ctx, f.msg, 0, "main", errors.New("boom"), "error processing message")
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waiting for the failure destination did not observe cancellation")
	}
	require.Equal(t, int32(0), dest.calls.Load())
	require.Equal(t, 1, f.source.NakCalls)
	require.Equal(t, 0, f.source.AckCalls)
}

func TestOnFailureAckErrorIsNotFollowedByNak(t *testing.T) {
	dest := &deliveryRunner{}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.source.AckErr = errors.New("ack failed")
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, f.source.AckCalls)
	require.Equal(t, 0, f.source.NakCalls)
	require.Contains(t, f.logs.String(), "failed to ack message after failure delivery")
}

func TestOnFailureDestinationErrorIsLogged(t *testing.T) {
	dest := &deliveryRunner{process: failWith(errors.New("destination down"))}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.Contains(t, f.logs.String(), "destination down")
	require.Contains(t, f.logs.String(), "failure destination failed")
}

func TestOnFailureRecordCarriesOnlySourceState(t *testing.T) {
	dest := &deliveryRunner{}
	mainRunner := &deliveryRunner{process: func(_ context.Context, input *message.RunnerInput) error {
		input.SetData([]byte("transformed"))
		input.AddMetadata("step", "1")
		input.AddMetadata("reply.status", "500")
		input.SetResponse(&message.Response{StatusCode: 202, Body: []byte("ok")})
		return errors.New("boom")
	}}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.onFailureRunners[0].Config.Type = "dest"
	source := &httpSourceMessage{Adapter: testutil.NewAdapter([]byte("original"), map[string]string{"kind": "a"})}
	f.msg = message.NewRunnerMessage(source)
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)

	got := dest.lastInput(t)
	require.Equal(t, "original", string(got.data), "record must carry original source data")
	require.Equal(t, "a", got.metadata["kind"])
	require.NotContains(t, got.metadata, "step", "record must not carry runner metadata")
	require.NotContains(t, got.metadata, "reply.status")
	require.False(t, got.hasWorkspace)
	require.False(t, got.hasRequest, "record must not copy the HTTP request")
	require.False(t, got.hasResponse, "record must not copy the HTTP response")
	require.Equal(t, "0", got.metadata["eb.error.runnerIndex"])
	require.Equal(t, "main", got.metadata["eb.error.runnerType"])
	require.Equal(t, "transient", got.metadata["eb.error.class"])
	require.Equal(t, "boom", got.metadata["eb.error.message"])
	ts := got.metadata["eb.error.time"]
	parsed, err := time.Parse(time.RFC3339, ts)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(ts, "Z"), "time must be UTC: %s", ts)
	require.WithinDuration(t, time.Now(), parsed, time.Minute)
}

type httpSourceMessage struct{ *testutil.Adapter }

func (*httpSourceMessage) GetHTTPRequest() *message.HTTPRequest {
	return &message.HTTPRequest{Method: "POST", Path: "/events", Body: []byte("body")}
}

func TestOnFailureRecordErrorTextIsBoundedValidUTF8(t *testing.T) {
	dest := &deliveryRunner{}
	mainRunner := &deliveryRunner{process: failWith(errors.New(strings.Repeat("é", 1000)))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	text := dest.lastInput(t).metadata["eb.error.message"]
	require.Equal(t, 1024, len(text), "2-byte runes end exactly at the limit")
	require.True(t, utf8.ValidString(text))

	require.Equal(t, "bad\uFFFDbytes", boundedFailureText(errors.New("bad\xffbytes").Error()))
	require.Equal(t, strings.Repeat("a", 1023), boundedFailureText(strings.Repeat("a", 1023)+"é"))
	require.Equal(t, strings.Repeat("a", 1024), boundedFailureText(strings.Repeat("a", 1024)))
}

func TestOnFailureDestinationWorkspaceIsFreshAndClosed(t *testing.T) {
	dest := &deliveryRunner{workspaceNeeded: true}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	_, _, err := f.bridge.processRunnerMessage(context.Background(), f.msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)

	got := dest.lastInput(t)
	require.True(t, got.hasWorkspace, "destination requiring a workspace must receive one")
	_, statErr := os.Stat(got.workspaceDir)
	require.True(t, os.IsNotExist(statErr), "destination workspace must be closed after the call")
	require.Equal(t, 1, f.source.AckCalls)
}

func TestFailureDestinationGateSerialisesWithoutBlockingForever(t *testing.T) {
	b := &EventsBridge{}
	first := b.failureDestinationGate()
	require.Equal(t, first, b.failureDestinationGate(), "the gate must be created once")
}

// failEvent runs one main-pipeline failure through the bridge with a fresh source message.
func failEvent(t *testing.T, f *onFailureFixture, mainRunner *deliveryRunner) *testutil.Adapter {
	t.Helper()
	source := testutil.NewAdapter([]byte("payload"), nil)
	msg := message.NewRunnerMessage(source)
	_, keep, err := f.bridge.processRunnerMessage(context.Background(), msg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.False(t, keep)
	return source
}

func TestOnFailureTimeoutNaksAndNextEventProceeds(t *testing.T) {
	var calls atomic.Int32
	dest := &deliveryRunner{process: func(ctx context.Context, _ *message.RunnerInput) error {
		if calls.Add(1) == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 50 * time.Millisecond}

	first := failEvent(t, f, mainRunner)
	require.Equal(t, 1, first.NakCalls, "timed-out delivery must NAK the source")
	require.Equal(t, 0, first.AckCalls)
	require.Equal(t, []string{"failed"}, f.counter.got())

	second := failEvent(t, f, mainRunner)
	require.Equal(t, 1, second.AckCalls, "next event must acquire the released gate and be delivered")
	require.Equal(t, 0, second.NakCalls)
	require.Equal(t, []string{"failed", "delivered"}, f.counter.got())
	require.Equal(t, int32(2), dest.calls.Load())
}

func TestOnFailureIgnoringRunnerTimesOutAndRecovers(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	dest := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		return nil
	}}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 40 * time.Millisecond}
	first := failEvent(t, f, mainRunner)
	require.Equal(t, 1, first.NakCalls)
	require.Equal(t, 0, first.AckCalls)
	require.Equal(t, []string{"failed"}, f.counter.got())

	secondSource := testutil.NewAdapter([]byte("payload"), nil)
	secondMsg := message.NewRunnerMessage(secondSource)
	begin := time.Now()
	_, _, err := f.bridge.processRunnerMessage(context.Background(), secondMsg, 0, mainRunner, connectors.RunnerConfig{Type: "main"}, nil, nil)
	require.NoError(t, err)
	require.Less(t, time.Since(begin), 400*time.Millisecond, "abandoned call must not queue later failures")
	require.Equal(t, 1, secondSource.NakCalls)
	require.Equal(t, 0, secondSource.AckCalls)
	require.Equal(t, int32(1), dest.calls.Load())

	<-started
	close(release)
	for i := 0; i < 100 && len(f.bridge.failureGate) != 0; i++ {
		time.Sleep(time.Millisecond)
	}
	third := failEvent(t, f, mainRunner)
	require.Equal(t, 1, third.AckCalls, "delivery resumes after the ignored call returns")
	require.Equal(t, 0, third.NakCalls)
	require.Equal(t, []string{"failed", "failed", "delivered"}, f.counter.got())
}

func TestOnFailureCloseSkipsBusyRunnerAndClosesWhenIdle(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	dest := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
		close(started)
		<-release
		return nil
	}}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 80 * time.Millisecond}
	done := make(chan struct{})
	go func() { defer close(done); _ = failEvent(t, f, mainRunner) }()
	<-started
	err := f.bridge.Close()
	require.Error(t, err)
	require.Contains(t, err.Error(), "onFailure delivery still active")
	require.NotContains(t, err.Error(), "afterReply workers")
	require.Zero(t, dest.closeCount.Load(), "busy destination must remain open")
	close(release)
	<-done
	err = f.bridge.Close()
	require.NoError(t, err)
	require.Equal(t, int32(1), dest.closeCount.Load(), "idle destination closes")
}

func TestOnFailureCancelledWaiterDoesNotDelayClose(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	dest := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
		close(started)
		<-release
		return nil
	}}
	f := newOnFailureFixture(t, ackNakCaps, &deliveryRunner{}, dest)
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 2 * time.Second}
	first := make(chan error, 1)
	go func() { first <- f.bridge.deliverToFailureDestinations(context.Background(), f.msg, nil) }()
	<-started
	f.bridge.failureStateMu.Lock()
	activeDone := f.bridge.failureActiveDone
	f.bridge.failureStateMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	waiter := message.NewRunnerMessage(testutil.NewAdapter([]byte("waiter"), nil))
	require.ErrorIs(t, f.bridge.deliverToFailureDestinations(ctx, waiter, nil), context.DeadlineExceeded)
	f.bridge.failureStateMu.Lock()
	gotDone := f.bridge.failureActiveDone
	f.bridge.failureStateMu.Unlock()
	require.Equal(t, activeDone, gotDone, "a waiter must not replace the active delivery")
	close(release)
	require.NoError(t, <-first)
	<-activeDone

	closed := make(chan error, 1)
	go func() { closed <- f.bridge.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Close waited for a cancelled waiter")
	}
	require.Equal(t, int32(1), dest.closeCount.Load())
}

func TestOnFailureConcurrentAbandonAndRecovery(t *testing.T) {
	releases := make(chan chan struct{}, 1)
	started := make(chan struct{}, 1)
	dest := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
		release := <-releases
		started <- struct{}{}
		<-release
		return nil
	}}
	f := newOnFailureFixture(t, ackNakCaps, &deliveryRunner{}, dest)
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 50 * time.Millisecond}
	for range 8 {
		release := make(chan struct{})
		releases <- release
		results := make(chan error, 33)
		deliver := func() {
			record := message.NewRunnerMessage(testutil.NewAdapter([]byte("failure"), nil))
			results <- f.bridge.deliverToFailureDestinations(context.Background(), record, nil)
		}
		go deliver()
		<-started
		f.bridge.failureStateMu.Lock()
		activeDone := f.bridge.failureActiveDone
		f.bridge.failureStateMu.Unlock()
		for range 32 {
			go deliver()
		}
		for range 33 {
			select {
			case err := <-results:
				require.Error(t, err)
			case <-time.After(time.Second):
				close(release)
				t.Fatal("waiters did not wake when the active call was abandoned")
			}
		}
		close(release)
		<-activeDone
		// A healthy delivery between abandonments must restore the gate without
		// leaving waiters attached to a channel that will never signal again.
		releases <- release
		go deliver()
		<-started
		require.NoError(t, <-results)
	}
	require.NoError(t, f.bridge.Close())
	require.Equal(t, 1, dest.maxSeen, "destination calls must remain serialised")
}

func TestOnFailureCloseReportsActualBusyCause(t *testing.T) {
	for _, tc := range []struct {
		workers, delivery bool
		want              string
	}{
		{workers: true, want: "afterReply workers still running"},
		{delivery: true, want: "onFailure delivery still active"},
		{workers: true, delivery: true, want: "afterReply workers still running and onFailure delivery still active"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			b := &EventsBridge{}
			errs := b.closeRunnersAndServices(tc.workers, tc.delivery)
			require.Len(t, errs, 1)
			require.EqualError(t, errs[0], tc.want+"; skipping afterReply and onFailure runner and shared service closure")
		})
	}
}

func TestOnFailureTimeoutCoversEveryDestination(t *testing.T) {
	first := &deliveryRunner{process: func(ctx context.Context, _ *message.RunnerInput) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	second := &deliveryRunner{}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, first)
	f.bridge.onFailureRunners = append(f.bridge.onFailureRunners, RunnerItem{Runner: second, Config: connectors.RunnerConfig{Type: "second"}})
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 30 * time.Millisecond}

	source := failEvent(t, f, mainRunner)
	require.Equal(t, 1, source.NakCalls)
	require.Equal(t, int32(0), second.calls.Load(), "expired deadline must stop later destinations")
}

func TestOnFailureSuccessWithinGraceIsDelivered(t *testing.T) {
	dest := &deliveryRunner{process: func(context.Context, *message.RunnerInput) error {
		time.Sleep(60 * time.Millisecond)
		return nil
	}}
	mainRunner := &deliveryRunner{process: failWith(errors.New("boom"))}
	f := newOnFailureFixture(t, ackNakCaps, mainRunner, dest)
	f.bridge.cfg.OnFailure = &config.OnFailureConfig{Timeout: 10 * time.Millisecond}

	source := failEvent(t, f, mainRunner)
	require.Equal(t, 1, source.AckCalls, "a success within the grace period is delivered")
	require.Equal(t, 0, source.NakCalls)
	require.Equal(t, []string{"delivered"}, f.counter.got())
}

func TestOnFailureTimeoutDefaultsInCodeConfig(t *testing.T) {
	b := &EventsBridge{}
	require.Equal(t, 30*time.Second, b.onFailureTimeout(), "nil configuration")
	b.cfg = &config.Config{}
	require.Equal(t, 30*time.Second, b.onFailureTimeout(), "configuration without onFailure")
	b.cfg.OnFailure = &config.OnFailureConfig{Runners: []connectors.RunnerConfig{{Type: "http"}}}
	require.Equal(t, 30*time.Second, b.onFailureTimeout(), "zero timeout built in code")
	b.cfg.OnFailure.Timeout = time.Second
	require.Equal(t, time.Second, b.onFailureTimeout())
}

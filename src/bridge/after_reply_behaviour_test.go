package bridge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
)

const afterReplyWait = 5 * time.Second

type signalMessage struct {
	*testutil.Adapter
	acked    chan struct{}
	deadline time.Time
}

func newSignalMessage() *signalMessage {
	return &signalMessage{Adapter: testutil.NewAdapter([]byte("payload"), map[string]string{"kind": "a"}), acked: make(chan struct{})}
}

func (m *signalMessage) Ack(reply *message.Reply) error {
	defer close(m.acked)
	return m.Adapter.Ack(reply)
}

func (m *signalMessage) GetRequestDeadline() (time.Time, bool) {
	return m.deadline, !m.deadline.IsZero()
}

type closeCountingRunner struct {
	process func(context.Context) error
	calls   atomic.Int32
	closed  atomic.Int32
}

func (r *closeCountingRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	r.calls.Add(1)
	if r.process == nil {
		return nil
	}
	return r.process(ctx)
}

func (r *closeCountingRunner) Close() error { r.closed.Add(1); return nil }

func newAfterReplyBridge(runner connectors.Runner, messages ...*signalMessage) *EventsBridge {
	list := make([]*message.RunnerMessage, len(messages))
	for i, msg := range messages {
		list[i] = message.NewRunnerMessage(msg)
	}
	return &EventsBridge{
		cfg: &config.Config{
			Source:     connectors.SourceConfig{Buffer: len(list) + 1, Reply: true},
			AfterReply: &config.AfterReplyConfig{Workers: 1, QueueSize: 1, Timeout: afterReplyWait, DrainTimeout: afterReplyWait},
		},
		logger:            newTestLogger(),
		source:            &coverageTestSource{messages: list},
		afterReplyRunners: []RunnerItem{{Runner: runner, Config: connectors.RunnerConfig{Type: "job"}}},
	}
}

func runBridge(t *testing.T, b *EventsBridge) {
	t.Helper()
	if err := b.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func mustEvaluator(t *testing.T, expression string) *expreval.ExprEvaluator {
	t.Helper()
	evaluator, err := expreval.NewExprEvaluator(expression)
	if err != nil {
		t.Fatal(err)
	}
	return evaluator
}

func TestAfterReplyNotRunWhenMainPipelineDoesNotComplete(t *testing.T) {
	fail := &closeCountingRunner{process: func(context.Context) error { return errors.New("failed") }}
	for name, setup := range map[string]func(*EventsBridge, *signalMessage){
		"runner failure": func(b *EventsBridge, _ *signalMessage) {
			b.runners = []RunnerItem{{Runner: fail, Config: connectors.RunnerConfig{Type: "main"}}}
		},
		"filtered": func(b *EventsBridge, _ *signalMessage) {
			b.runners = []RunnerItem{{Config: connectors.RunnerConfig{Type: "pass"}, FilterEvaluator: mustEvaluator(t, "false")}}
		},
		"failed ack":       func(_ *EventsBridge, m *signalMessage) { m.AckErr = errors.New("ack failed") },
		"expired deadline": func(_ *EventsBridge, m *signalMessage) { m.deadline = time.Now().Add(-time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			msg := newSignalMessage()
			job := &closeCountingRunner{}
			// The deadline is read when the runner message is built, so set up the source first.
			setup(&EventsBridge{}, msg)
			b := newAfterReplyBridge(job, msg)
			setup(b, msg)
			runBridge(t, b)
			if got := job.calls.Load(); got != 0 {
				t.Fatalf("job calls = %d, want 0", got)
			}
		})
	}
}

func TestAfterReplyExpressions(t *testing.T) {
	for _, tc := range []struct {
		name, ifExpr, filterExpr string
		first, second            int32
	}{
		{name: "if false skips only that runner", ifExpr: "false", second: 1},
		{name: "filter ends the job", filterExpr: "false", first: 1},
		{name: "if error ends the job", ifExpr: `int("x") > 0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := newSignalMessage()
			first, second := &closeCountingRunner{}, &closeCountingRunner{}
			b := newAfterReplyBridge(first, msg)
			if tc.ifExpr != "" {
				b.afterReplyRunners[0].IfEvaluator = mustEvaluator(t, tc.ifExpr)
			}
			if tc.filterExpr != "" {
				b.afterReplyRunners[0].FilterEvaluator = mustEvaluator(t, tc.filterExpr)
			}
			b.afterReplyRunners = append(b.afterReplyRunners, RunnerItem{Runner: second, Config: connectors.RunnerConfig{Type: "second"}})
			runBridge(t, b)
			if first.calls.Load() != tc.first || second.calls.Load() != tc.second {
				t.Fatalf("calls = %d/%d, want %d/%d", first.calls.Load(), second.calls.Load(), tc.first, tc.second)
			}
			if msg.AckCalls != 1 || msg.NakCalls != 0 {
				t.Fatalf("settlement: ack=%d nak=%d", msg.AckCalls, msg.NakCalls)
			}
		})
	}
}

func TestAfterReplyOutlivesSourceDeadline(t *testing.T) {
	msg := newSignalMessage()
	msg.deadline = time.Now().Add(200 * time.Millisecond)
	var jobErr error
	job := &closeCountingRunner{process: func(ctx context.Context) error {
		time.Sleep(time.Until(msg.deadline) + 50*time.Millisecond)
		jobErr = ctx.Err()
		return nil
	}}
	runBridge(t, newAfterReplyBridge(job, msg))
	if job.calls.Load() != 1 || jobErr != nil {
		t.Fatalf("calls=%d context error=%v", job.calls.Load(), jobErr)
	}
}

func TestAfterReplyJobTimeoutStopsJob(t *testing.T) {
	msg := newSignalMessage()
	var jobErr error
	job := &closeCountingRunner{process: func(ctx context.Context) error {
		<-ctx.Done()
		jobErr = ctx.Err()
		return jobErr
	}}
	next := &closeCountingRunner{}
	b := newAfterReplyBridge(job, msg)
	b.cfg.AfterReply.Timeout = 20 * time.Millisecond
	b.afterReplyRunners = append(b.afterReplyRunners, RunnerItem{Runner: next, Config: connectors.RunnerConfig{Type: "next", OnError: "continue"}})
	b.afterReplyRunners[0].Config.OnError = "continue"
	runBridge(t, b)
	if !errors.Is(jobErr, context.DeadlineExceeded) || next.calls.Load() != 0 {
		t.Fatalf("error=%v next calls=%d", jobErr, next.calls.Load())
	}
}

func TestAfterReplyFullQueueDropsWithoutBlockingReplies(t *testing.T) {
	messages := []*signalMessage{newSignalMessage(), newSignalMessage(), newSignalMessage(), newSignalMessage()}
	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	job := &closeCountingRunner{process: func(context.Context) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	}}
	b := newAfterReplyBridge(job)
	drops := &dropSignal{Observer: telemetry.NoopObserver(), dropped: make(chan struct{}, len(messages))}
	b.metrics = drops
	events := make(chan *message.RunnerMessage)
	b.source = &channelSource{events: events}
	done := make(chan error, 1)
	go func() { done <- b.Run(context.Background()) }()

	events <- message.NewRunnerMessage(messages[0])
	waitFor(t, started, "first job")
	for _, msg := range messages[1:] {
		events <- message.NewRunnerMessage(msg)
		waitFor(t, msg.acked, "reply while the job is blocked")
	}
	// Release only after both overflowing jobs were dropped: the reply precedes the enqueue.
	for range 2 {
		waitFor(t, drops.dropped, "dropped job")
	}
	close(events)
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// One job was running and one queued; the others were dropped.
	if got := job.calls.Load(); got != 2 {
		t.Fatalf("job calls = %d, want 2", got)
	}
}

func TestAfterReplyDrainTimeoutCancelsJobThenClosesRunner(t *testing.T) {
	msg := newSignalMessage()
	var cancelled atomic.Bool
	job := &closeCountingRunner{process: func(ctx context.Context) error {
		<-ctx.Done()
		cancelled.Store(true)
		return ctx.Err()
	}}
	b := newAfterReplyBridge(job, msg)
	b.cfg.AfterReply.DrainTimeout = 20 * time.Millisecond
	runBridge(t, b)
	if !cancelled.Load() {
		t.Fatal("job was not cancelled")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if job.closed.Load() != 1 {
		t.Fatalf("runner closes = %d, want 1", job.closed.Load())
	}
}

func TestAfterReplyRunnerStuckAfterCancellationIsNotClosed(t *testing.T) {
	msg := newSignalMessage()
	release := make(chan struct{})
	job := &closeCountingRunner{process: func(context.Context) error { <-release; return nil }}
	b := newAfterReplyBridge(job, msg)
	b.cfg.AfterReply.DrainTimeout = 20 * time.Millisecond
	service := &closeCountingRunner{}
	b.services = map[string]connectors.Service{"shared": service}
	runBridge(t, b)
	if err := b.Close(); err == nil {
		t.Fatal("expected Close to report the stuck worker")
	}
	if job.closed.Load() != 0 {
		t.Fatal("runner closed while still processing")
	}
	if service.closed.Load() != 0 {
		t.Fatal("service closed while worker is running")
	}
	close(release)
	waitFor(t, b.afterReplyDone, "worker exit")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if job.closed.Load() != 1 || service.closed.Load() != 1 {
		t.Fatal("resources not closed after worker exited")
	}
}

func TestAfterReplyCloseConcurrentWithRun(t *testing.T) {
	b := newAfterReplyBridge(&closeCountingRunner{})
	events := make(chan *message.RunnerMessage)
	b.source = &channelSource{events: events}
	done := make(chan error, 1)
	go func() { done <- b.Run(context.Background()) }()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	}()
	for range 20 {
		events <- message.NewRunnerMessage(newSignalMessage())
	}
	close(events)
	waitFor(t, closed, "Close")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAfterReplyRequiresReplyCapability(t *testing.T) {
	withRunners := &config.Config{AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{{Type: "pass"}}}}
	for _, tc := range []struct {
		name         string
		cfg          *config.Config
		known, reply bool
		wantErr      bool
	}{
		{name: "unknown", cfg: withRunners, wantErr: true},
		{name: "unsupported", cfg: withRunners, known: true, wantErr: true},
		{name: "supported", cfg: withRunners, known: true, reply: true},
		{name: "stage disabled", cfg: &config.Config{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &EventsBridge{cfg: tc.cfg, settlementCapabilitiesKnown: tc.known, settlementCapabilities: connectors.SettlementCapabilities{Reply: tc.reply}}
			if err := b.checkAfterReplySupport(); (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

type channelSource struct{ events chan *message.RunnerMessage }

func (s *channelSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	return s.events, nil
}

func (*channelSource) Close() error { return nil }

func waitFor(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(afterReplyWait):
		t.Fatalf("timed out waiting for %s", what)
	}
}

type afterReplyObserver struct {
	*recordingObserver
	outcomes []string
	depth    int64
}

func (o *afterReplyObserver) AfterReplyOutcome(outcome string) {
	o.outcomes = append(o.outcomes, outcome)
}
func (o *afterReplyObserver) AfterReplyQueueDepth(delta int64) { o.depth += delta }

func TestAfterReplyJobOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		setup      func(*testing.T, *EventsBridge)
	}{
		{"success", "succeeded", func(*testing.T, *EventsBridge) {}},
		{"filtered", "filtered", func(t *testing.T, b *EventsBridge) {
			b.afterReplyRunners[0].FilterEvaluator = mustEvaluator(t, "false")
		}},
		{"expression error", "failed", func(t *testing.T, b *EventsBridge) {
			b.afterReplyRunners[0].IfEvaluator = mustEvaluator(t, `int("x") > 0`)
		}},
		{"failure", "failed", func(_ *testing.T, b *EventsBridge) {
			b.afterReplyRunners[0].Runner = &closeCountingRunner{process: func(context.Context) error { return errors.New("failure") }}
		}},
		{"continued failure", "succeeded", func(_ *testing.T, b *EventsBridge) {
			b.afterReplyRunners[0].Config.OnError = "continue"
			b.afterReplyRunners[0].Runner = &closeCountingRunner{process: func(context.Context) error { return errors.New("failure") }}
		}},
		{"timeout", "cancelled", func(_ *testing.T, b *EventsBridge) {
			b.cfg.AfterReply.Timeout = time.Millisecond
			b.afterReplyRunners[0].Runner = &closeCountingRunner{process: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newAfterReplyBridge(&closeCountingRunner{})
			o := &afterReplyObserver{recordingObserver: &recordingObserver{}}
			b.metrics = o
			tc.setup(t, b)
			b.runAfterReplyJob(context.Background(), message.NewRunnerMessage(newSignalMessage()))
			if len(o.outcomes) != 1 || o.outcomes[0] != tc.want {
				t.Fatalf("outcomes = %v, want %s", o.outcomes, tc.want)
			}
		})
	}
}

func TestAfterReplyQueueDropMetrics(t *testing.T) {
	b := newAfterReplyBridge(&closeCountingRunner{})
	o := &afterReplyObserver{recordingObserver: &recordingObserver{}}
	b.metrics = o
	b.afterReplyQueue = make(chan *message.RunnerMessage, 1)
	b.enqueueAfterReply(message.NewRunnerMessage(newSignalMessage()))
	b.enqueueAfterReply(message.NewRunnerMessage(newSignalMessage()))
	b.afterReplyClosed = true
	b.enqueueAfterReply(message.NewRunnerMessage(newSignalMessage()))
	if len(o.outcomes) != 2 || o.outcomes[0] != "dropped" || o.outcomes[1] != "dropped" || o.depth != 1 {
		t.Fatalf("outcomes = %v, depth = %d", o.outcomes, o.depth)
	}
	queued := <-b.afterReplyQueue
	b.afterReplyDepth(-1)
	_ = queued.CloseWorkspace()
}

func TestAfterReplyDiscardMetrics(t *testing.T) {
	b := newAfterReplyBridge(&closeCountingRunner{})
	o := &afterReplyObserver{recordingObserver: &recordingObserver{}}
	b.metrics = o
	b.cfg.AfterReply.DrainTimeout = time.Millisecond
	b.afterReplyQueue = make(chan *message.RunnerMessage, 1)
	b.afterReplyDone = make(chan struct{})
	b.afterReplyCancel = func() {}
	b.enqueueAfterReply(message.NewRunnerMessage(newSignalMessage()))
	b.drainAfterReply()
	if len(o.outcomes) != 1 || o.outcomes[0] != "dropped" || o.depth != 0 {
		t.Fatalf("outcomes = %v, depth = %d", o.outcomes, o.depth)
	}
}

type dropSignal struct {
	telemetry.Observer
	dropped chan struct{}
}

func (s *dropSignal) AfterReplyOutcome(outcome string) {
	if outcome == "dropped" {
		s.dropped <- struct{}{}
	}
}

func (*dropSignal) AfterReplyQueueDepth(int64) {}

type releasedMessage struct {
	*testutil.Adapter
	released atomic.Bool
}

func (m *releasedMessage) Ack(r *message.Reply) error {
	m.released.Store(true)
	return m.Adapter.Ack(r)
}
func (m *releasedMessage) GetData() ([]byte, error) {
	if m.released.Load() {
		return []byte("garbage"), nil
	}
	return m.Adapter.GetData()
}
func (m *releasedMessage) GetMetadata() (map[string]string, error) {
	if m.released.Load() {
		return map[string]string{"kind": "garbage"}, nil
	}
	return m.Adapter.GetMetadata()
}
func TestAfterReplySnapshotsBeforeAck(t *testing.T) {
	src := &releasedMessage{Adapter: testutil.NewAdapter([]byte("payload"), map[string]string{"kind": "a"})}
	var data []byte
	var metadata map[string]string
	runner := traceTestRunner{process: func(_ context.Context, input *message.RunnerInput) error {
		var err error
		data, err = input.GetData()
		if err != nil {
			return err
		}
		metadata, err = input.GetMetadata()
		return err
	}}
	b := newAfterReplyBridge(runner)
	b.source = &coverageTestSource{messages: []*message.RunnerMessage{message.NewRunnerMessage(src)}}
	runBridge(t, b)
	if string(data) != "payload" || metadata["kind"] != "a" {
		t.Fatalf("snapshot data=%q metadata=%v", data, metadata)
	}
}

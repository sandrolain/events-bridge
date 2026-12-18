package bridge

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

type afterReplyFuncRunner struct{ process func(context.Context) error }

func (r *afterReplyFuncRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	return r.process(ctx)
}

func (*afterReplyFuncRunner) Close() error { return nil }

func TestAfterReplyRunnerFailurePolicy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   string
		wantNext bool
	}{{name: "default"}, {name: "continue", policy: "continue", wantNext: true}} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := testutil.NewAdapter([]byte("payload"), nil)
			called := false
			b := &EventsBridge{
				cfg:    &config.Config{Source: connectors.SourceConfig{Buffer: 1, Reply: true}, AfterReply: &config.AfterReplyConfig{Workers: 1, QueueSize: 1, Timeout: time.Second, DrainTimeout: time.Second}},
				logger: newTestLogger(),
				source: &coverageTestSource{messages: []*message.RunnerMessage{message.NewRunnerMessage(adapter)}},
				afterReplyRunners: []RunnerItem{
					{Runner: &afterReplyFuncRunner{process: func(context.Context) error { return errors.New("failed") }}, Config: connectors.RunnerConfig{Type: "first", OnError: tc.policy}},
					{Runner: &afterReplyFuncRunner{process: func(context.Context) error { called = true; return nil }}, Config: connectors.RunnerConfig{Type: "second"}},
				},
			}
			if err := b.Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			if called != tc.wantNext {
				t.Fatalf("next runner called = %v, want %v", called, tc.wantNext)
			}
			if adapter.AckCalls != 1 || adapter.NakCalls != 0 {
				t.Fatalf("settlement: ack=%d nak=%d", adapter.AckCalls, adapter.NakCalls)
			}
		})
	}
}

type blockedAfterReplyRunner struct {
	started chan struct{}
	release chan struct{}
}

func (r *blockedAfterReplyRunner) Process(context.Context, *message.RunnerInput) error {
	close(r.started)
	<-r.release
	return nil
}

func (r *blockedAfterReplyRunner) Close() error { return nil }

func TestAfterReplyRunAndRepeatedClose(t *testing.T) {
	adapter := testutil.NewAdapter([]byte("payload"), nil)
	runner := &blockedAfterReplyRunner{started: make(chan struct{}), release: make(chan struct{})}
	released := false
	defer func() {
		if !released {
			close(runner.release)
		}
	}()
	bridge := &EventsBridge{
		cfg: &config.Config{
			Source: connectors.SourceConfig{Buffer: 1, Reply: true},
			AfterReply: &config.AfterReplyConfig{
				Workers: 1, QueueSize: 1, Timeout: 5 * time.Second, DrainTimeout: 5 * time.Second,
			},
		},
		logger:            newTestLogger(),
		source:            &coverageTestSource{messages: []*message.RunnerMessage{message.NewRunnerMessage(adapter)}},
		afterReplyRunners: []RunnerItem{{Runner: runner, Config: connectors.RunnerConfig{Type: "test"}}},
	}
	runDone := make(chan error, 1)
	go func() { runDone <- bridge.Run(context.Background()) }()
	select {
	case <-runner.started:
	case <-time.After(5 * time.Second):
		t.Fatal("afterReply runner did not start")
	}
	reply, ok := adapter.AckData.(*message.Reply)
	if !ok || string(reply.Data) != "payload" || adapter.AckCalls != 1 {
		t.Fatalf("source reply missing while afterReply runner blocked: %#v", adapter.AckData)
	}
	select {
	case err := <-runDone:
		t.Fatalf("Run returned while afterReply runner blocked: %v", err)
	default:
	}
	close(runner.release)
	released = true
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not drain afterReply runner")
	}
	for i := 0; i < 2; i++ {
		if err := bridge.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

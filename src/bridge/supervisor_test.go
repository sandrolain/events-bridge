package bridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type supervisorTestSource struct {
	produce func(context.Context) (<-chan *message.RunnerMessage, error)
	close   func() error
}

func (s *supervisorTestSource) Produce(ctx context.Context, _ int) (<-chan *message.RunnerMessage, error) {
	return s.produce(ctx)
}

func (s *supervisorTestSource) Close() error {
	if s.close != nil {
		return s.close()
	}
	return nil
}

func testSupervisorConfig(names ...string) *config.Config {
	cfg := &config.Config{}
	for _, name := range names {
		cfg.Pipelines = append(cfg.Pipelines, config.PipelineConfig{
			Name: name, Source: connectors.SourceConfig{Type: "test"},
		})
	}
	return cfg
}

func testSupervisorBridge(source connectors.Source) *EventsBridge {
	return &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Type: "test"}},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)), source: source,
		services: make(map[string]connectors.Service), sharedObservability: true,
	}
}

func TestNewSupervisorClosesCreatedBridgesOnPartialFailure(t *testing.T) {
	var closed atomic.Int32
	builds := 0
	_, err := newSupervisor(testSupervisorConfig("one", "two"), slog.New(slog.NewTextHandler(io.Discard, nil)), func(_ *config.Config, _ *slog.Logger, _ *observabilityComponents, _ *dedupStore, _ ...bridgeOption) (*EventsBridge, error) {
		builds++
		if builds == 2 {
			return nil, errors.New("constructor failed")
		}
		return testSupervisorBridge(&supervisorTestSource{
			produce: func(context.Context) (<-chan *message.RunnerMessage, error) { return nil, nil },
			close:   func() error { closed.Add(1); return nil },
		}), nil
	})
	if err == nil || !strings.Contains(err.Error(), `pipeline "two"`) {
		t.Fatalf("newSupervisor() error = %v, want named pipeline failure", err)
	}
	if got := closed.Load(); got != 1 {
		t.Fatalf("closed bridges = %d, want 1", got)
	}
}

func TestSupervisorRunCancelsOthersOnPipelineError(t *testing.T) {
	started := make(chan struct{})
	ctxCanceled := make(chan struct{})
	failing := testSupervisorBridge(&supervisorTestSource{produce: func(context.Context) (<-chan *message.RunnerMessage, error) {
		<-started // fail only once the other pipeline is running
		return nil, errors.New("source failed")
	}})
	blocked := testSupervisorBridge(&supervisorTestSource{produce: func(ctx context.Context) (<-chan *message.RunnerMessage, error) {
		close(started)
		go func() { <-ctx.Done(); close(ctxCanceled) }()
		return make(chan *message.RunnerMessage), nil
	}})
	s := &Supervisor{logger: failing.logger, bridges: []*EventsBridge{failing, blocked}, pipelines: []config.ResolvedPipeline{{Name: "fail"}, {Name: "wait"}}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- s.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("blocked pipeline did not start")
	}
	select {
	case err := <-result:
		if err == nil || !strings.Contains(err.Error(), `pipeline "fail"`) {
			t.Fatalf("Run() error = %v, want failing pipeline error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after pipeline failure")
	}
	select {
	case <-ctxCanceled:
	case <-time.After(time.Second):
		t.Fatal("other pipeline context was not canceled")
	}
}

func TestSupervisorRunWaitsForOtherPipelineAfterOneFinishes(t *testing.T) {
	finished := testSupervisorBridge(&supervisorTestSource{produce: func(context.Context) (<-chan *message.RunnerMessage, error) {
		messages := make(chan *message.RunnerMessage)
		close(messages)
		return messages, nil
	}})
	blocked := testSupervisorBridge(&supervisorTestSource{produce: func(context.Context) (<-chan *message.RunnerMessage, error) {
		return make(chan *message.RunnerMessage), nil
	}})
	s := &Supervisor{logger: finished.logger, bridges: []*EventsBridge{finished, blocked}, pipelines: []config.ResolvedPipeline{{Name: "done"}, {Name: "wait"}}}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- s.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-result:
		t.Fatalf("Run() returned early: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not finish after cancellation")
	}
}

func TestSupervisorCloseAbandonsBridgeAndKeepsDedupStore(t *testing.T) {
	closeStarted := make(chan struct{})
	allowClose := make(chan struct{})
	source := &supervisorTestSource{
		produce: func(context.Context) (<-chan *message.RunnerMessage, error) { return nil, nil },
		close:   func() error { close(closeStarted); <-allowClose; return nil },
	}
	store := newDedupStore(time.Minute, 10)
	key := dedupKey{1}
	store.claim(key)
	store.confirm(key)
	s := &Supervisor{
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		components: &observabilityComponents{},
		pipelines:  []config.ResolvedPipeline{{Name: "slow"}},
		bridges:    []*EventsBridge{testSupervisorBridge(source)}, stores: []*dedupStore{store},
		closeTimeout: 20 * time.Millisecond,
	}
	if err := s.Close(); err == nil || !strings.Contains(err.Error(), "abandoned") {
		t.Fatalf("Close() error = %v, want abandoned pipeline", err)
	}
	if got := store.claim(key); got != claimDone {
		t.Fatalf("store claim after abandoned close = %v, want claimDone", got)
	}
	select {
	case <-closeStarted:
	case <-time.After(time.Second):
		t.Fatal("bridge close did not start")
	}
	close(allowClose)
}

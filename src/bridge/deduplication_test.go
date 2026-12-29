package bridge

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

type dedupMessage struct {
	*testutil.Adapter
	id      string
	settled chan string
}

func (m *dedupMessage) GetID() []byte { return []byte(m.id) }
func (m *dedupMessage) Ack(*message.Reply) error {
	m.settled <- "ack"
	return m.AckErr
}
func (m *dedupMessage) Nak() error { m.settled <- "nak"; return nil }

type dedupSource struct{ messages chan *message.RunnerMessage }

func (s *dedupSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	return s.messages, nil
}
func (s *dedupSource) Close() error   { return nil }
func (s *dedupSource) StableEventID() {}

type unstableSource struct{ connectors.Source }

type dedupHarness struct {
	t      *testing.T
	source *dedupSource
	done   chan error
}

// startDedup runs a bridge with one runner. The configure functions change the bridge before it starts.
func startDedup(t *testing.T, cfg config.DeduplicationConfig, item RunnerItem, configure ...func(*EventsBridge)) *dedupHarness {
	t.Helper()
	source := &dedupSource{messages: make(chan *message.RunnerMessage)}
	b := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Type: "test", Buffer: 1}, Deduplication: &cfg},
		logger: newTestLogger(), source: source, runners: []RunnerItem{item},
	}
	if err := b.initializeDeduplication(); err != nil {
		t.Fatal(err)
	}
	for _, apply := range configure {
		apply(b)
	}
	h := &dedupHarness{t: t, source: source, done: make(chan error, 1)}
	go func() { h.done <- b.Run(context.Background()) }()
	t.Cleanup(func() {
		close(source.messages)
		if err := <-h.done; err != nil {
			t.Error(err)
		}
	})
	return h
}

func (h *dedupHarness) send(id string, metadata map[string]string) *dedupMessage {
	m := &dedupMessage{Adapter: testutil.NewAdapter([]byte("x"), metadata), id: id, settled: make(chan string, 1)}
	h.source.messages <- message.NewRunnerMessage(m)
	return m
}

func (h *dedupHarness) expect(m *dedupMessage, want string) {
	h.t.Helper()
	select {
	case got := <-m.settled:
		if got != want {
			h.t.Fatalf("settlement = %s, want %s", got, want)
		}
	case <-time.After(5 * time.Second):
		h.t.Fatal("message was not settled")
	}
}

func runnerItem(r connectors.Runner) RunnerItem {
	return RunnerItem{Runner: r, Config: connectors.RunnerConfig{Type: "job"}}
}

func TestDeduplicationSkipsProcessedEvent(t *testing.T) {
	runner := &closeCountingRunner{}
	h := startDedup(t, config.DeduplicationConfig{}, runnerItem(runner))
	h.expect(h.send("one", nil), "ack")
	h.expect(h.send("one", nil), "ack")
	h.expect(h.send("two", nil), "ack")
	if got := runner.calls.Load(); got != 2 {
		t.Fatalf("runner calls = %d, want 2", got)
	}
}

func TestDeduplicationByMetadataAndMissingKey(t *testing.T) {
	runner := &closeCountingRunner{}
	h := startDedup(t, config.DeduplicationConfig{Metadata: "webhook-id"}, runnerItem(runner))
	for _, send := range []struct{ id, key string }{{"1", "a"}, {"2", "a"}, {"3", ""}, {"3", ""}} {
		h.expect(h.send(send.id, map[string]string{"webhook-id": send.key}), "ack")
	}
	if got := runner.calls.Load(); got != 3 {
		t.Fatalf("runner calls = %d, want 3", got)
	}
}

func TestDeduplicationReleasesFailedEvent(t *testing.T) {
	fail := true
	runner := &closeCountingRunner{process: func(context.Context) error {
		if fail {
			fail = false
			return errors.New("boom")
		}
		return nil
	}}
	h := startDedup(t, config.DeduplicationConfig{}, runnerItem(runner))
	h.expect(h.send("one", nil), "nak")
	h.expect(h.send("one", nil), "ack")
	if got := runner.calls.Load(); got != 2 {
		t.Fatalf("runner calls = %d, want 2", got)
	}
}

func TestDeduplicationKeepsFilteredAndFailedAckEvents(t *testing.T) {
	runner := &closeCountingRunner{}
	item := runnerItem(runner)
	item.FilterEvaluator = mustEvaluator(t, "false")
	h := startDedup(t, config.DeduplicationConfig{}, item)
	first := &dedupMessage{Adapter: testutil.NewAdapter(nil, nil), id: "f", settled: make(chan string, 1)}
	first.AckErr = errors.New("ack failed")
	h.source.messages <- message.NewRunnerMessage(first)
	h.expect(first, "ack")
	h.expect(h.send("f", nil), "ack")
	if got := runner.calls.Load(); got != 1 {
		t.Fatalf("runner calls = %d, want 1", got)
	}
}

func TestDeduplicationRejectsCopyInFlightAndFullStore(t *testing.T) {
	release := make(chan struct{})
	runner := &closeCountingRunner{process: func(context.Context) error { <-release; return nil }}
	item := runnerItem(runner)
	item.Config.Routines = 2
	h := startDedup(t, config.DeduplicationConfig{MaxKeys: 1}, item)
	first := h.send("one", nil)
	h.expect(h.send("one", nil), "nak")
	h.expect(h.send("two", nil), "nak")
	close(release)
	h.expect(first, "ack")
}

func TestDeduplicationAfterFailureDestination(t *testing.T) {
	runner := &closeCountingRunner{process: func(context.Context) error { return errors.New("boom") }}
	dest := &closeCountingRunner{}
	h := startDedup(t, config.DeduplicationConfig{}, runnerItem(runner), func(b *EventsBridge) {
		b.onFailureRunners = []RunnerItem{runnerItem(dest)}
		b.settlementCapabilitiesKnown = true
		b.settlementCapabilities = connectors.SettlementCapabilities{Ack: true, Nak: true}
	})
	h.expect(h.send("one", nil), "ack")
	h.expect(h.send("one", nil), "ack")
	if got := runner.calls.Load(); got != 1 {
		t.Fatalf("runner calls = %d, want 1", got)
	}
}

func TestDeduplicationNeedsStableSourceID(t *testing.T) {
	b := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Type: "kafka"}, Deduplication: &config.DeduplicationConfig{}},
		logger: newTestLogger(), source: unstableSource{},
	}
	if err := b.initializeDeduplication(); err == nil || !strings.Contains(err.Error(), "deduplication.metadata") {
		t.Fatalf("error = %v, want a request for deduplication.metadata", err)
	}
	b.cfg.Deduplication.Metadata = "id"
	if err := b.initializeDeduplication(); err != nil {
		t.Fatal(err)
	}
}

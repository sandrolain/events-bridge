package main

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/jonboulle/clockwork"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := &SourceConfig{Schedule: "*/5 * * * *"}
	s, err := newSource(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.cfg.Timezone != "UTC" || s.cfg.Overlap != "skip" || s.cfg.MaxConcurrent != 1 || s.cfg.RunTimeout != 5*time.Minute {
		t.Fatalf("defaults: %+v", s.cfg)
	}
	_ = s.Close()
	for _, bad := range []*SourceConfig{{}, {Schedule: "* * * * *", Timezone: "bad/zone"}, {Schedule: "bad", Timezone: "UTC"}, {Schedule: "CRON_TZ=UTC"}, {Schedule: "TZ=UTC 0 0 * * *"}, {Schedule: ""}, {Schedule: "0 0 0 1 1 1 2026"}} {
		if _, err := newSource(bad, nil); err == nil {
			t.Fatalf("expected invalid config: %+v", bad)
		}
	}
}

func TestSchedulerSourceCanRestartAfterClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	cfg := &SourceConfig{Schedule: "* * * * *", Timezone: "UTC"}
	for i := 0; i < 3; i++ {
		source, err := NewSource(cfg)
		if err != nil {
			t.Fatal(err)
		}
		stream, err := source.Produce(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if stream == nil {
			t.Fatal("Produce returned a nil stream")
		}
		if err := source.Close(); err != nil {
			t.Fatal(err)
		}
		if err := source.Close(); err != nil {
			t.Fatal(err)
		}
	}
	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 10*time.Millisecond)
}

func TestOverlapOutcomeMatrix(t *testing.T) {
	for _, policy := range []string{overlapSkip, overlapConcurrent, overlapQueue} {
		for _, outcome := range []string{"ack", "nak", "timeout"} {
			t.Run(policy+"/"+outcome, func(t *testing.T) {
				runOverlapOutcome(t, policy, outcome)
			})
		}
	}
}

func runOverlapOutcome(t *testing.T, policy, outcome string) {
	t.Helper()
	c := clockwork.NewFakeClockAt(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	done := make(chan struct{}, 1)
	runTimeout := time.Hour
	if outcome == "timeout" {
		runTimeout = 30 * time.Second
	}
	s, err := newSource(&SourceConfig{Schedule: "* * * * *", Overlap: policy, MaxConcurrent: 2, RunTimeout: runTimeout}, c)
	if err != nil {
		t.Fatal(err)
	}
	s.onTick = func() { done <- struct{}{} }
	ch, err := s.Produce(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	advance := func(d time.Duration) { advanceAndWait(t, c, done, d) }
	first := emitAfterAdvance(t, advance, ch)
	assertSequence(t, first, "1")
	if outcome != "timeout" && (policy == overlapSkip || policy == overlapQueue) {
		advance(time.Minute)
		assertEmittedCount(t, ch, 0)
	}
	if outcome != "timeout" && policy == overlapConcurrent {
		runConcurrentOverlap(t, advance, ch)
	}
	settleOutcome(t, outcome, c, done, first)
	if outcome == "timeout" {
		assertEmittedCount(t, ch, 0)
		return
	}
	switch policy {
	case overlapQueue:
		queued := awaitMessage(t, ch)
		waitForTick(t, done)
		assertSequence(t, queued, "2")
		queued.GetOriginal().Ack(nil)
	case overlapSkip:
		advance(time.Minute)
		recovered := emitAfterAdvance(t, advance, ch)
		assertSequence(t, recovered, "2")
		recovered.GetOriginal().Ack(nil)
	default:
		first.GetOriginal().Ack(nil)
	}
	assertEmittedCount(t, ch, 0)
}

func runConcurrentOverlap(t *testing.T, advance func(time.Duration), ch <-chan *message.RunnerMessage) {
	advance(time.Minute)
	second := awaitMessage(t, ch)
	assertSequence(t, second, "2")
	advance(time.Minute)
	assertEmittedCount(t, ch, 0)
	second.GetOriginal().Ack(nil)
	advance(time.Minute)
	third := emitAfterAdvance(t, advance, ch)
	assertSequence(t, third, "3")
	third.GetOriginal().Ack(nil)
}

func settleOutcome(t *testing.T, outcome string, c *clockwork.FakeClock, done <-chan struct{}, first *message.RunnerMessage) {
	t.Helper()
	switch outcome {
	case "timeout":
		waitForClock(t, c)
		c.Advance(30 * time.Second)
	case "ack":
		first.GetOriginal().Ack(nil)
	case "nak":
		first.GetOriginal().Nak()
	}
}

func advanceAndWait(t *testing.T, c *clockwork.FakeClock, done <-chan struct{}, d time.Duration) {
	t.Helper()
	waitForClock(t, c)
	c.Advance(d)
	waitForTick(t, done)
}

func waitForTick(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("tick processing did not complete")
	}
}
func waitForClock(t *testing.T, c *clockwork.FakeClock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.BlockUntilContext(ctx, 1); err != nil {
		t.Fatal(err)
	}
}
func awaitMessage(t *testing.T, ch <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(time.Second):
		t.Fatal("scheduled tick did not emit")
		return nil
	}
}
func emitAfterAdvance(t *testing.T, advance func(time.Duration), ch <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	advance(time.Minute)
	return awaitMessage(t, ch)
}
func assertSequence(t *testing.T, m *message.RunnerMessage, want string) {
	t.Helper()
	if got := sequence(t, m); got != want {
		t.Fatalf("sequence=%s want=%s", got, want)
	}
}
func assertEmittedCount(t *testing.T, ch <-chan *message.RunnerMessage, want int) {
	t.Helper()
	if got := len(ch); got != want {
		t.Fatalf("emitted count=%d want=%d", got, want)
	}
}

func sequence(t *testing.T, m *message.RunnerMessage) string {
	t.Helper()
	meta, _ := m.GetMetadata()
	return meta["scheduler.sequence"]
}

func TestSettledTicksDoNotLeakGoroutines(t *testing.T) {
	base := runtime.NumGoroutine()
	c := clockwork.NewFakeClockAt(time.Now())
	for i := 0; i < 4; i++ {
		s, err := newSource(&SourceConfig{Schedule: "* * * * * *", WithSeconds: true}, c)
		if err != nil {
			t.Fatal(err)
		}
		ch, err := s.Produce(context.Background(), 256)
		if err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 20; j++ {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			if err := c.BlockUntilContext(ctx, 1); err != nil {
				cancel()
				t.Fatal(err)
			}
			cancel()
			c.Advance(time.Second)
			select {
			case m := <-ch:
				m.GetOriginal().Ack(nil)
			case <-time.After(time.Second):
				t.Fatal("clock tick missing")
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, cfg := range []*SourceConfig{{Schedule: "bad"}, {Schedule: "* * * * *", Timezone: "invalid"}} {
		if _, err := newSource(cfg, c); err == nil {
			t.Fatalf("constructor accepted %+v", cfg)
		}
	}
	for _, produce := range []bool{false, true} {
		s, err := newSource(&SourceConfig{Schedule: "* * * * *"}, c)
		if err != nil {
			t.Fatal(err)
		}
		if produce {
			if _, err := s.Produce(context.Background(), 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+2 {
		t.Fatalf("goroutines grew: before=%d after=%d", base, n)
	}
}

func TestSlowPipelineClockDropsAndRecovers(t *testing.T) {
	c := clockwork.NewFakeClockAt(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	s, err := newSource(&SourceConfig{Schedule: "* * * * * *", WithSeconds: true, Overlap: overlapConcurrent, MaxConcurrent: 4, RunTimeout: time.Minute}, c)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := s.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan struct{}, 1)
	s.onTick = func() { done <- struct{}{} }
	step := func() {
		advanceAndWait(t, c, done, time.Second)
	}
	step()
	first := awaitMessage(t, ch)
	assertSequence(t, first, "1")
	step()
	assertEmittedCount(t, ch, 1)
	step()
	assertEmittedCount(t, ch, 1)
	first.GetOriginal().Ack(nil)
	second := awaitMessage(t, ch)
	assertSequence(t, second, "2")
	second.GetOriginal().Ack(nil)
	step()
	recovered := awaitMessage(t, ch)
	assertSequence(t, recovered, "4")
	recovered.GetOriginal().Ack(nil)
}

func TestRestartDoesNotCatchUp(t *testing.T) {
	c := clockwork.NewFakeClockAt(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c.Advance(3 * time.Hour)
	s, err := newSource(&SourceConfig{Schedule: "0 * * * *"}, c)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := s.Produce(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.BlockUntilContext(ctx, 1); err != nil {
		t.Fatal(err)
	}
	c.Advance(59 * time.Minute)
	if len(ch) != 0 {
		t.Fatalf("restart replayed missed ticks: emitted=%d", len(ch))
	}
	c.Advance(time.Minute)
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("next scheduled tick did not emit")
	}
}

func TestRomeDSTScheduleFiring(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start time.Time
		wants []time.Time
	}{
		// gocron v2.23.2 skips Rome's nonexistent 02:30 on spring-forward day and
		// fires once at the first 02:30 on fall-back day (the CEST occurrence).
		{"spring-transition", time.Date(2027, 3, 28, 0, 0, 0, 0, time.UTC), []time.Time{time.Date(2027, 3, 29, 0, 30, 0, 0, time.UTC)}},
		{"fall-transition", time.Date(2027, 10, 31, 0, 0, 0, 0, time.UTC), []time.Time{time.Date(2027, 10, 31, 0, 30, 0, 0, time.UTC), time.Date(2027, 11, 1, 1, 30, 0, 0, time.UTC)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clockwork.NewFakeClockAt(tc.start)
			s, err := newSource(&SourceConfig{Schedule: "30 2 * * *", Timezone: "Europe/Rome"}, c)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.Produce(context.Background(), 4); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			for _, want := range tc.wants {
				next, err := s.job.NextRun()
				if err != nil {
					t.Fatal(err)
				}
				c.Advance(want.Sub(c.Now()))
				select {
				case m := <-mustChannel(t, s):
					meta, _ := m.GetMetadata()
					got, parseErr := time.Parse(time.RFC3339Nano, meta["scheduler.firedAt"])
					if parseErr != nil || !got.Equal(want) {
						t.Fatalf("gocron %s next=%s emitted=%s want=%s: %v", "v2.23.2", next, meta["scheduler.firedAt"], want, parseErr)
					}
					m.GetOriginal().Ack(nil)
				case <-time.After(time.Second):
					t.Fatalf("scheduled DST tick for %s did not emit", want)
				}
			}
		})
	}
}

func mustChannel(t *testing.T, s *schedulerSource) <-chan *message.RunnerMessage {
	t.Helper()
	if s.channel == nil {
		t.Fatal("source channel was not initialized")
	}
	return s.channel
}

func TestTickMetadataPayloadAndSettlement(t *testing.T) {
	clock := clockwork.NewFakeClockAt(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := &SourceConfig{Schedule: "0 * * * *", Timezone: "UTC", Payload: "body", Metadata: map[string]string{"static": "yes"}}
	s, err := newSource(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := s.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	s.tick()
	select {
	case got := <-ch:
		data, _ := got.GetData()
		meta, _ := got.GetMetadata()
		if string(data) != "body" || meta["static"] != "yes" || meta["scheduler.sequence"] != "1" || meta["scheduler.expression"] != cfg.Schedule {
			t.Fatalf("message data=%q metadata=%v", data, meta)
		}
		got.GetOriginal().Ack(nil)
		got.GetOriginal().Ack(nil)
	case <-time.After(time.Second):
		t.Fatal("tick not emitted")
	}
	if s.inflight != 0 {
		t.Fatal("settlement did not release slot")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOverlapPoliciesAndFullChannel(t *testing.T) {
	for _, policy := range []string{"skip", "concurrent", "queue"} {
		t.Run(policy, func(t *testing.T) {
			c := clockwork.NewFakeClockAt(time.Now())
			cfg := &SourceConfig{Schedule: "* * * * * *", WithSeconds: true, Timezone: "UTC", Overlap: policy, MaxConcurrent: 2}
			s, e := newSource(cfg, c)
			if e != nil {
				t.Fatal(e)
			}
			ch, e := s.Produce(context.Background(), 1)
			if e != nil {
				t.Fatal(e)
			}
			s.tick()
			if policy == "queue" {
				s.tick()
				if !s.pending {
					t.Fatal("missing queued tick")
				}
			} else {
				s.tick()
			}
			var msg *message.RunnerMessage
			select {
			case msg = <-ch:
			case <-time.After(time.Second):
				t.Fatal("tick not emitted")
			}
			msg.GetOriginal().Nak()
			if policy == "queue" {
				select {
				case <-ch:
				case <-time.After(time.Second):
					t.Fatal("queued tick missing")
				}
			}
			_ = s.Close()
		})
	}
	c := clockwork.NewFakeClockAt(time.Now())
	s, err := newSource(&SourceConfig{Schedule: "* * * * * *", WithSeconds: true, Timezone: "UTC"}, c)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := s.Produce(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	s.tick()
	s.tick()
	if s.inflight != 1 || len(ch) != 1 {
		t.Fatalf("effective zero-buffer capacity did not admit exactly one tick: inflight=%d queued=%d", s.inflight, len(ch))
	}
	(<-ch).GetOriginal().Ack(nil)
	_ = s.Close()
}

func TestRunOnStartAndCloseBeforeProduce(t *testing.T) {
	s, err := newSource(&SourceConfig{Schedule: "* * * * * *", WithSeconds: true, Timezone: "UTC", RunOnStart: true}, clockwork.NewFakeClockAt(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	ch, err := s.Produce(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("startup tick missing")
	}
	_ = s.Close()
	s, err = newSource(&SourceConfig{Schedule: "* * * * *", Timezone: "UTC"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if _, err = s.Produce(context.Background(), 1); err == nil {
		t.Fatal("produce after close succeeded")
	}
}

func TestRunTimeoutReleasesSlotAndRomeTimezone(t *testing.T) {
	start := time.Date(2026, 3, 29, 0, 59, 0, 0, time.UTC)
	c := clockwork.NewFakeClockAt(start)
	s, err := newSource(&SourceConfig{Schedule: "* * * * * *", WithSeconds: true, Timezone: "Europe/Rome", RunTimeout: time.Minute}, c)
	if err != nil {
		t.Fatal(err)
	}
	s.channel = make(chan *message.RunnerMessage, 1)
	ch := (<-chan *message.RunnerMessage)(s.channel)
	s.tick()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("tick not emitted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.BlockUntilContext(ctx, 1); err != nil {
		t.Fatalf("fake clock did not register timeout: %v", err)
	}
	c.Advance(time.Minute)
	deadline := time.After(time.Second)
	for {
		s.mu.Lock()
		n := s.inflight
		s.mu.Unlock()
		if n == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timeout did not release slot")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	s.mu.Lock()
	loc, _ := time.LoadLocation(s.cfg.Timezone)
	local := start.In(loc)
	s.mu.Unlock()
	if local.Hour() != 1 || local.Minute() != 59 {
		t.Fatalf("unexpected pre-DST local time: %v", local)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseRacesWithTickWithoutSendOnClosedChannel(t *testing.T) {
	s, err := newSource(&SourceConfig{Schedule: "* * * * * *", WithSeconds: true}, clockwork.NewFakeClockAt(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Produce(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); s.tick() }()
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ticks did not stop")
	}
}

var _ message.SourceMessage = (*scheduleMessage)(nil)

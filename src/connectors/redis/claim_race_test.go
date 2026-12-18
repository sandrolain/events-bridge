package main

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/message"
)

type claimRaceHook struct{ entered, release chan struct{} }

func (h *claimRaceHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}
func (h *claimRaceHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *claimRaceHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch c := cmd.(type) {
		case *redis.XAutoClaimCmd:
			close(h.entered)
			select {
			case <-h.release:
			case <-ctx.Done():
				return ctx.Err()
			}
			c.SetVal([]redis.XMessage{{ID: "1-0", Values: map[string]interface{}{"data": "event"}}}, "0-0")
			return nil
		case *redis.IntCmd:
			c.SetVal(1)
			return nil
		}
		return next(ctx, cmd)
	}
}
func TestClaimDoesNotRedispatchConcurrentAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	h := &claimRaceHook{make(chan struct{}), make(chan struct{})}
	client := redis.NewClient(&redis.Options{Addr: "unused"})
	defer client.Close() //nolint:errcheck
	client.AddHook(h)
	s := &RedisStreamSource{config: &SourceConfig{Stream: "stream", ConsumerGroup: "group", ClaimMinIdle: time.Second}, slog: slog.Default(), client: client, ctx: ctx, c: make(chan *message.RunnerMessage, 2), inFlight: make(map[string]struct{})}
	if err := s.dispatch(redis.XMessage{ID: "1-0", Values: map[string]interface{}{"data": "event"}}, "data"); err != nil {
		t.Fatal(err)
	}
	m := <-s.c
	claimDone := make(chan error, 1)
	go func() { claimDone <- s.claimPending("stream", "data") }()
	select {
	case <-h.entered:
	case <-ctx.Done():
		t.Fatal("claim did not start")
	}
	ackDone := make(chan error, 1)
	go func() { ackDone <- m.Ack(nil) }()
	close(h.release)
	for _, result := range []<-chan error{claimDone, ackDone} {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("operation timed out")
		}
	}
	select {
	case <-s.c:
		t.Fatal("claimed entry was dispatched again")
	default:
	}
}

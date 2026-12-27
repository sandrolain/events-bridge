package broker

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maragu.dev/goqite"
)

func BenchmarkBrokerEndToEnd(b *testing.B) {
	for _, subscribers := range []int{1, 3} {
		for _, interval := range []time.Duration{200 * time.Millisecond, 0} {
			for _, publishers := range []int{1, 64} {
				name := fmt.Sprintf("subscribers=%d/sync=%s/publishers=%d", subscribers, interval, publishers)
				b.Run(name, func(b *testing.B) {
					runEndToEndBenchmark(b, b.N, subscribers, interval, publishers, 0, false)
				})
			}
		}
	}
}

func BenchmarkBrokerBacklog(b *testing.B) {
	for _, dead := range []bool{false, true} {
		state := "delayed"
		if dead {
			state = "dead"
		}
		b.Run(state, func(b *testing.B) {
			runEndToEndBenchmark(b, b.N, 3, 200*time.Millisecond, 64, 10000, dead)
		})
	}
}

//nolint:gocyclo // the setup, load and report of one benchmark
func runEndToEndBenchmark(b *testing.B, events, subscribers int, interval time.Duration, publishers, backlog int, dead bool) {
	b.Helper()
	if events == 0 {
		return
	}
	subs := make([]Subscription, subscribers)
	for i := range subs {
		subs[i] = Subscription{Pipeline: fmt.Sprintf("p%d", i), Topic: "events", MaxDeliveries: 1}
		if !dead {
			subs[i].MaxDeliveries = 5
		}
		if backlog > 0 && !dead {
			subs[i].RetryDelay = time.Hour
			subs[i].MaxRetryDelay = time.Hour
		}
	}
	bctx := context.Background()
	broker, err := Open(bctx, Options{Path: b.TempDir() + "/events.db", SyncInterval: interval, MaxPending: backlog + events + 100, Subscriptions: subs})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := broker.Close(); err != nil {
			b.Error(err)
		}
	}()
	if backlog > 0 {
		prepareBacklog(b, broker, backlog, dead)
	}

	type eventAcks struct {
		ch chan struct{}
	}
	var mu sync.Mutex
	waiting := make(map[string]eventAcks, events)
	acked := make(chan string, 64)
	ctx, cancel := context.WithCancel(bctx)
	defer cancel()
	var workers sync.WaitGroup
	for i := range subs {
		consumer, err := broker.Consumer(subs[i].Pipeline, "events")
		if err != nil {
			b.Fatal(err)
		}
		startConsumer(ctx, cancel, b, &workers, consumer, acked)
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			select {
			case body := <-acked:
				mu.Lock()
				pending, ok := waiting[body]
				if ok {
					pending.ch <- struct{}{}
				}
				mu.Unlock()
			case <-ctx.Done():
				return
			}
		}
	}()

	latencies := make([]int64, events)
	var next atomic.Int64
	b.ResetTimer()
	var publishersGroup sync.WaitGroup
	for range publishers {
		publishersGroup.Add(1)
		go func() {
			defer publishersGroup.Done()
			for {
				id := int(next.Add(1) - 1)
				if id >= events {
					return
				}
				body := benchmarkBody(id)
				key := string(body)
				completion := make(chan struct{}, subscribers)
				mu.Lock()
				waiting[key] = eventAcks{ch: completion}
				mu.Unlock()
				start := time.Now()
				if err := broker.Publish(ctx, "events", body, 0); err != nil {
					if ctx.Err() == nil {
						b.Error(err)
					}
					cancel()
					return
				}
				latencies[id] = time.Since(start).Nanoseconds()
				for range subscribers {
					select {
					case <-completion:
					case <-ctx.Done():
						return
					}
				}
				mu.Lock()
				delete(waiting, key)
				mu.Unlock()
			}
		}()
	}
	publishersGroup.Wait()
	b.StopTimer()
	cancel()
	workers.Wait()
	if b.Failed() {
		return
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	elapsed := b.Elapsed().Seconds()
	b.ReportMetric(float64(events)/elapsed, "events/s")
	b.ReportMetric(float64(latencies[len(latencies)/2])/float64(time.Millisecond), "p50-publish-ms")
	p99 := (len(latencies)*99 + 99) / 100
	if p99 > len(latencies) {
		p99 = len(latencies)
	}
	b.ReportMetric(float64(latencies[p99-1])/float64(time.Millisecond), "p99-publish-ms")
}

// startConsumer receives and acknowledges in separate goroutines, like the internal source.
func startConsumer(ctx context.Context, cancel context.CancelFunc, b *testing.B, workers *sync.WaitGroup, consumer *Consumer, acked chan<- string) {
	deliveries := make(chan *Delivery, 64)
	workers.Add(2)
	go func() {
		defer workers.Done()
		for {
			delivery, err := consumer.Receive(ctx)
			if err != nil {
				if ctx.Err() == nil {
					b.Error(err)
					cancel()
				}
				return
			}
			select {
			case deliveries <- delivery:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		defer workers.Done()
		for {
			select {
			case delivery := <-deliveries:
				if err := delivery.Ack(ctx); err != nil {
					b.Error(err)
					cancel()
					return
				}
				select {
				case acked <- string(delivery.Body):
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}

func prepareBacklog(b *testing.B, broker *Broker, count int, dead bool) {
	ctx := context.Background()
	queue := broker.queues.byName["p0/events"]
	destination := queue.retryName()
	due := timestamp(time.Now().Add(time.Hour))
	if dead {
		destination = queue.deadName()
		due = timestamp(time.Now())
	}
	err := broker.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for i := range count {
			if err := queue.main.SendTx(ctx, tx, goqite.Message{Body: benchmarkBody(-i - 1)}); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, "UPDATE goqite SET queue = ?, timeout = ?, received = 1 WHERE queue = ?", destination, due, queue.name)
		return err
	}, func() {
		if dead {
			queue.stats.Dead += count
		} else {
			queue.stats.Delayed += count
			queue.nextRetry = due
		}
	})
	if err != nil {
		b.Fatal(err)
	}
}

func benchmarkBody(id int) []byte {
	body := make([]byte, 1024)
	binary.LittleEndian.PutUint64(body, uint64(id)) // #nosec G115 -- the bits only make bodies unique
	return body
}

func BenchmarkBrokerSavepoint(b *testing.B) {
	for _, mode := range []string{"runOperation", "invoke"} {
		b.Run(mode, func(b *testing.B) {
			broker, err := Open(context.Background(), Options{Path: b.TempDir() + "/events.db", SyncInterval: 0})
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := broker.Close(); err != nil {
					b.Error(err)
				}
			}()
			if err := broker.do(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, "CREATE TEMP TABLE benchmark_insert (value INTEGER)")
				return err
			}, nil); err != nil {
				b.Fatal(err)
			}
			insert := func(ctx context.Context, tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, "INSERT INTO benchmark_insert(value) VALUES (1)")
				return err
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tx, err := broker.conn.BeginTx(context.Background(), nil)
				if err != nil {
					b.Fatal(err)
				}
				for range 256 {
					if mode == "runOperation" {
						_, err = runOperation(context.Background(), tx, insert)
					} else {
						err = invoke(context.Background(), tx, insert)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Rollback(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*256), "ns/op")
		})
	}
}

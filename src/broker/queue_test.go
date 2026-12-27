package broker

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

func testQueues(t *testing.T, limit int, subscriptions ...Subscription) (*Broker, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return openTestBroker(t, Options{MaxPending: limit, Subscriptions: subscriptions}), ctx
}

func subscribeTest(t *testing.T, b *Broker, pipeline string) *Consumer {
	t.Helper()
	c, err := b.Consumer(pipeline, "events")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func receiveTest(t *testing.T, ctx context.Context, c *Consumer) *Delivery {
	t.Helper()
	d, err := c.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func publishTest(t *testing.T, ctx context.Context, b *Broker, body string) {
	t.Helper()
	if err := b.Publish(ctx, "events", []byte(body), 0); err != nil {
		t.Fatal(err)
	}
}

func expectQueue(t *testing.T, b *Broker, name string, want QueueStats) {
	t.Helper()
	if got := b.Stats().Queues[name]; got != want {
		t.Fatalf("queue %q = %+v, want %+v", name, got, want)
	}
}

func TestQueueAtomicFanOut(t *testing.T) {
	b, ctx := testQueues(t, 2, Subscription{Pipeline: "a", Topic: "events"}, Subscription{Pipeline: "b", Topic: "events"})
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TRIGGER reject_fanout BEFORE INSERT ON goqite
			WHEN new.queue = 'b/events' AND new.body = x'626164'
			BEGIN SELECT raise(ABORT, 'rejected event'); END`)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(ctx, "events", []byte("bad"), 0); err == nil {
		t.Fatal("expected fan-out failure")
	}
	expectCount(t, b, 0)
	expectQueue(t, b, "a/events", QueueStats{})
	expectQueue(t, b, "b/events", QueueStats{})
	publishTest(t, ctx, b, "good")
	for _, pipeline := range []string{"a", "b"} {
		d := receiveTest(t, ctx, subscribeTest(t, b, pipeline))
		if string(d.Body) != "good" || d.Attempt != 1 {
			t.Fatalf("%s delivery = %+v", pipeline, d)
		}
	}
}

func TestQueueLimitAndPublishWait(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"}, Subscription{Pipeline: "b", Topic: "events"})
	publishTest(t, ctx, b, "first")
	a := receiveTest(t, ctx, subscribeTest(t, b, "a"))
	if err := a.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	c := subscribeTest(t, b, "b")
	held := receiveTest(t, ctx, c)
	if dead, err := held.Nak(ctx); err != nil || dead {
		t.Fatalf("Nak = %v, %v", dead, err)
	}
	expectQueue(t, b, "b/events", QueueStats{Delayed: 1})
	if err := b.Publish(ctx, "events", []byte("second"), 15*time.Millisecond); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Publish = %v, want ErrQueueFull", err)
	}
	expectQueue(t, b, "a/events", QueueStats{})
	result := make(chan error, 1)
	go func() { result <- b.Publish(ctx, "events", []byte("second"), 3*time.Second) }()
	select {
	case err := <-result:
		t.Fatalf("Publish completed while full: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	if err := receiveTest(t, ctx, c).Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	expectQueue(t, b, "a/events", QueueStats{Pending: 1})
	expectQueue(t, b, "b/events", QueueStats{Pending: 1})
}

func TestQueueRetryAndDead(t *testing.T) {
	sub := Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 4, RetryDelay: 20 * time.Millisecond, MaxRetryDelay: 35 * time.Millisecond}
	b, ctx := testQueues(t, 1, sub)
	c := subscribeTest(t, b, "a")
	publishTest(t, ctx, b, "retry")
	var id string
	for attempt := 1; attempt <= sub.MaxDeliveries; attempt++ {
		d := receiveTest(t, ctx, c)
		if attempt == 1 {
			id = string(d.ID)
		}
		if d.Attempt != attempt || string(d.ID) != id || string(d.Body) != "retry" {
			t.Fatalf("unexpected delivery on attempt %d: %+v", attempt, d)
		}
		start := time.Now()
		dead, err := d.Nak(ctx)
		if err != nil || dead != (attempt == sub.MaxDeliveries) {
			t.Fatalf("Nak on attempt %d = %v, %v", attempt, dead, err)
		}
		if _, err := d.Nak(ctx); !errors.Is(err, ErrDeliverySettled) {
			t.Fatalf("repeated Nak = %v", err)
		}
		if dead {
			break
		}
		if want := []time.Duration{20, 35, 35}[attempt-1] * time.Millisecond; c.queue.retryDelay(attempt) != want {
			t.Fatalf("retry delay = %v, want %v", c.queue.retryDelay(attempt), want)
		}
		if attempt == 1 {
			short, cancel := context.WithDeadline(ctx, start.Add(5*time.Millisecond))
			_, err := c.Receive(short)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Receive before retry = %v", err)
			}
		}
	}
	expectQueue(t, b, "a/events", QueueStats{Dead: 1})
	publishTest(t, ctx, b, "room again")
}

func TestQueueConsumerRelease(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1})
	c := subscribeTest(t, b, "a")
	if _, err := b.Consumer("a", "events"); !errors.Is(err, ErrConsumerActive) {
		t.Fatalf("second consumer = %v", err)
	}
	publishTest(t, ctx, b, "release")
	first := receiveTest(t, ctx, c)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Ack(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ack after close = %v", err)
	}
	if _, err := first.Nak(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Nak after close = %v", err)
	}
	d := receiveTest(t, ctx, subscribeTest(t, b, "a"))
	if d.ID != first.ID || d.Attempt != 1 {
		t.Fatalf("released delivery = %+v", d)
	}
	if err := d.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Ack(ctx); !errors.Is(err, ErrDeliverySettled) {
		t.Fatalf("repeated Ack = %v", err)
	}
	expectQueue(t, b, "a/events", QueueStats{})
}

func TestQueueConsumerRetriesFailedRelease(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	c := subscribeTest(t, b, "a")
	publishTest(t, ctx, b, "release")
	first := receiveTest(t, ctx, c)
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TRIGGER reject_release BEFORE UPDATE ON goqite
			WHEN old.queue = 'a/events' AND old.timeout = '9999-12-31T23:59:59.999Z'
			BEGIN SELECT raise(ABORT, 'rejected release'); END`)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err == nil {
		t.Fatal("Close succeeded while claim release was rejected")
	}
	if _, err := b.Consumer("a", "events"); err == nil {
		t.Fatal("Subscribe succeeded while claim release was rejected")
	}
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DROP TRIGGER reject_release")
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	replacement, err := b.Consumer("a", "events")
	if err != nil {
		t.Fatal(err)
	}
	released := receiveTest(t, ctx, replacement)
	if released.ID != first.ID || released.Attempt != 1 || string(released.Body) != "release" {
		t.Fatalf("released delivery = %+v", released)
	}
}

func TestQueueCrashRecovery(t *testing.T) {
	initialSubs := []Subscription{
		{Pipeline: "a", Topic: "events", MaxDeliveries: 2},
		{Pipeline: "b", Topic: "events", MaxDeliveries: 2},
	}
	subs := []Subscription{
		{Pipeline: "a", Topic: "events", MaxDeliveries: 2},
		{Pipeline: "b", Topic: "events", MaxDeliveries: 1},
	}
	b, ctx := testQueues(t, 2, initialSubs...)
	publishTest(t, ctx, b, "recover")
	// Rows are ordered by their creation time in milliseconds, so keep the two apart.
	time.Sleep(2 * time.Millisecond)
	publishTest(t, ctx, b, "next")
	a := receiveTest(t, ctx, subscribeTest(t, b, "a"))
	receiveTest(t, ctx, subscribeTest(t, b, "b"))
	// Discard volatile consumer ownership before closing the SQLite connection.
	b.queues.mu.Lock()
	for _, q := range b.queues.byName {
		q.consumer = nil
	}
	b.queues.mu.Unlock()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openTestBroker(t, Options{Path: b.options.Path, Subscriptions: subs})
	expectQueue(t, reopened, "a/events", QueueStats{Pending: 2})
	expectQueue(t, reopened, "b/events", QueueStats{Pending: 2})
	d := receiveTest(t, ctx, subscribeTest(t, reopened, "a"))
	if d.ID != a.ID || d.Attempt != 2 {
		t.Fatalf("recovered delivery = %+v", d)
	}
	bConsumer := subscribeTest(t, reopened, "b")
	next := receiveTest(t, ctx, bConsumer)
	if string(next.Body) != "next" || next.Attempt != 1 {
		t.Fatalf("delivery after exhausted row = %+v", next)
	}
	expectQueue(t, reopened, "b/events", QueueStats{Pending: 1, Dead: 1})
	if err := next.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	unconfigured := openTestBroker(t, Options{Path: b.options.Path})
	names, err := unconfigured.UnsubscribedQueues(ctx)
	if err != nil || !reflect.DeepEqual(names, []string{"a/events", "b/events/dead"}) {
		t.Fatalf("UnsubscribedQueues = %v, %v", names, err)
	}
	if err := unconfigured.Close(); err != nil {
		t.Fatal(err)
	}
	again := openTestBroker(t, Options{Path: b.options.Path, Subscriptions: subs})
	if released := receiveTest(t, ctx, subscribeTest(t, again, "a")); released.ID != d.ID || released.Attempt != 2 {
		t.Fatalf("delivery after graceful broker close = %+v", released)
	}
}

func TestQueueConcurrentPublishers(t *testing.T) {
	const limit = 7
	b, ctx := testQueues(t, limit, Subscription{Pipeline: "a", Topic: "events"}, Subscription{Pipeline: "b", Topic: "events"})
	var group sync.WaitGroup
	results := make(chan error, 64)
	for range cap(results) {
		group.Go(func() { results <- b.Publish(ctx, "events", nil, 0) })
	}
	group.Wait()
	close(results)
	count := 0
	for err := range results {
		switch {
		case err == nil:
			count++
		case errors.Is(err, ErrQueueFull):
		default:
			t.Fatal(err)
		}
	}
	if count != limit {
		t.Fatalf("successful publications = %d, want %d", count, limit)
	}
	expectQueue(t, b, "a/events", QueueStats{Pending: limit})
	expectQueue(t, b, "b/events", QueueStats{Pending: limit})
	expectCount(t, b, 2*limit)
}

func TestQueueCloseDuringReceive(t *testing.T) {
	for _, closeBroker := range []bool{false, true} {
		name := "consumer"
		if closeBroker {
			name = "broker"
		}
		t.Run(name, func(t *testing.T) {
			b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
			c := subscribeTest(t, b, "a")
			waiting := &receiveWaitContext{Context: ctx, waiting: make(chan struct{})}
			result := make(chan error, 1)
			go func() {
				_, err := c.Receive(waiting)
				result <- err
			}()
			select {
			case <-waiting.waiting:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			closeTarget := c.Close
			if closeBroker {
				closeTarget = b.Close
			}
			if err := closeTarget(); err != nil {
				t.Fatal(err)
			}
			if err := <-result; !errors.Is(err, ErrClosed) {
				t.Fatalf("Receive = %v, want ErrClosed", err)
			}
		})
	}
}

type receiveWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *receiveWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestQueueReceiveWakesAfterCommit(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	c := subscribeTest(t, b, "a")
	if _, err := b.conn.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		t.Fatal(err)
	}
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			CREATE TABLE queue_parent (id INTEGER PRIMARY KEY);
			CREATE TABLE queue_child (id INTEGER REFERENCES queue_parent(id) DEFERRABLE INITIALLY DEFERRED);
			CREATE TRIGGER queue_fail_commit AFTER INSERT ON goqite WHEN new.body = x'626164'
			BEGIN INSERT INTO queue_child VALUES (1); END;`)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	waiting := &receiveWaitContext{Context: ctx, waiting: make(chan struct{})}
	type outcome struct {
		delivery *Delivery
		err      error
	}
	result := make(chan outcome, 1)
	go func() {
		d, err := c.Receive(waiting)
		result <- outcome{d, err}
	}()
	select {
	case <-waiting.waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := b.Publish(ctx, "events", []byte("bad"), 0); err == nil {
		t.Fatal("expected commit failure")
	}
	if got := b.Stats().CommitErrors; got != 1 {
		t.Fatalf("commit errors = %d, want 1", got)
	}
	expectQueue(t, b, "a/events", QueueStats{})
	publishTest(t, ctx, b, "good")
	got := <-result
	if got.err != nil || string(got.delivery.Body) != "good" {
		t.Fatalf("Receive = %+v, %v", got.delivery, got.err)
	}
}

func TestPublishersShareCommit(t *testing.T) {
	const count = 16
	b, ctx := testQueues(t, count, Subscription{Pipeline: "a", Topic: "events"})
	resume := pauseWriter(t, b)
	results := make(chan error, count)
	for range count {
		go func() { results <- b.Publish(ctx, "events", nil, 0) }()
	}
	waitPending(t, b, count)
	expectQueue(t, b, "a/events", QueueStats{})
	if err := b.Publish(ctx, "events", nil, 0); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Publish with all slots reserved = %v", err)
	}
	before := b.Stats().Commits
	resume()
	for range count {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	// The blocking operation commits separately from the concurrent publishes.
	if got := b.Stats().Commits - before; got != 2 {
		t.Fatalf("commits = %d, want 2", got)
	}
	expectQueue(t, b, "a/events", QueueStats{Pending: count})
}

func TestConsumerCloseRejectsQueuedReceive(t *testing.T) {
	b, ctx := testQueues(t, 2, Subscription{Pipeline: "a", Topic: "events"})
	c := subscribeTest(t, b, "a")
	publishTest(t, ctx, b, "claimed")
	publishTest(t, ctx, b, "available")
	first := receiveTest(t, ctx, c)

	resume := pauseWriter(t, b)
	received := make(chan error, 1)
	go func() {
		_, err := c.Receive(ctx)
		received <- err
	}()
	waitPending(t, b, 1)
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	waitPending(t, b, 2)
	resume()
	if err := <-received; !errors.Is(err, ErrClosed) {
		t.Fatalf("queued Receive = %v, want ErrClosed", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	replacement := subscribeTest(t, b, "a")
	seen := false
	for range 2 {
		d := receiveTest(t, ctx, replacement)
		if d.Attempt != 1 {
			t.Fatalf("attempt = %d, want 1", d.Attempt)
		}
		seen = seen || d.ID == first.ID
	}
	if !seen {
		t.Fatal("replacement consumer did not receive the released claim")
	}
}

func TestConcurrentSettlementOnlyAppliesOnce(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1})
	publishTest(t, ctx, b, "event")
	d := receiveTest(t, ctx, subscribeTest(t, b, "a"))
	resume := pauseWriter(t, b)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { _, err := d.Nak(ctx); first <- err }()
	waitPending(t, b, 1)
	go func() { second <- d.Ack(ctx) }()
	waitPending(t, b, 2)
	resume()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; !errors.Is(err, ErrDeliverySettled) {
		t.Fatalf("second settlement = %v, want ErrDeliverySettled", err)
	}
	expectQueue(t, b, "a/events", QueueStats{Dead: 1})
	expectCount(t, b, 1)
}

func TestSubscriptionNamesAndUnknownTopic(t *testing.T) {
	for _, sub := range []Subscription{
		{Pipeline: "a/b", Topic: "events"},
		{Pipeline: "a", Topic: "events/retry"},
	} {
		if _, err := normalizeSubscriptions([]Subscription{sub}); err == nil {
			t.Fatalf("accepted subscription %+v", sub)
		}
	}
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	if err := b.Publish(ctx, "unknown", nil, time.Second); !errors.Is(err, ErrUnknownSubscription) {
		t.Fatalf("Publish = %v, want ErrUnknownSubscription", err)
	}
	if got := b.Stats().Commits; got != 0 {
		t.Fatalf("commits = %d, want 0", got)
	}
}

func TestUnsubscribedQueuesFiltersOwnedQueues(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO goqite(queue, body) VALUES
			('a/events', x''), ('a/events/retry', x''), ('a/events/dead', x''),
			('old/events/retry', x''), ('old/events', x''), ('a/events/retry/dead', x'')`)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	want := []string{"a/events/retry/dead", "old/events", "old/events/retry"}
	if got, err := b.UnsubscribedQueues(ctx); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("UnsubscribedQueues = %v, %v, want %v", got, err, want)
	}
}

func TestReceivePollsWhenPendingRowIsNotReady(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	c := subscribeTest(t, b, "a")
	publishTest(t, ctx, b, "event")
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE goqite SET timeout = ?", timestamp(time.Now().Add(400*time.Millisecond)))
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	before := b.Stats().Commits
	d := receiveTest(t, ctx, c)
	if string(d.Body) != "event" || b.Stats().Commits-before < 2 {
		t.Fatalf("Receive = %+v after %d commits, want an empty attempt followed by delivery", d, b.Stats().Commits-before)
	}
}

func TestCanceledPublishReleasesReservation(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	resume := pauseWriter(t, b)
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- b.Publish(canceled, "events", []byte("canceled"), 0) }()
	waitPending(t, b, 1)
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Publish = %v", err)
	}
	second := make(chan error, 1)
	go func() { second <- b.Publish(ctx, "events", []byte("replacement"), 0) }()
	waitPending(t, b, 2)
	resume()
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if d := receiveTest(t, ctx, subscribeTest(t, b, "a")); string(d.Body) != "replacement" {
		t.Fatalf("event = %q, want replacement", d.Body)
	}
}

package broker

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestPublishAtDelaysFirstAttempt(t *testing.T) {
	b, ctx := testQueues(t, 2, Subscription{Pipeline: "a", Topic: "events"})
	c := subscribeTest(t, b, "a")
	due := time.Now().Add(180 * time.Millisecond)
	if err := b.PublishAt(ctx, "events", []byte("delayed"), 0, due); err != nil {
		t.Fatal(err)
	}
	expectQueue(t, b, "a/events", QueueStats{Delayed: 1})
	short, cancel := context.WithDeadline(ctx, due.Add(-60*time.Millisecond))
	defer cancel()
	if d, err := c.Receive(short); d != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Receive before due = %v, %v", d, err)
	}
	d := receiveTest(t, ctx, c)
	if string(d.Body) != "delayed" || d.Attempt != 1 {
		t.Fatalf("delayed delivery = %+v", d)
	}
}

func TestPublishAtImmediateAndDueOrder(t *testing.T) {
	b, ctx := testQueues(t, 4, Subscription{Pipeline: "a", Topic: "events"})
	c := subscribeTest(t, b, "a")
	if err := b.PublishAt(ctx, "events", []byte("later"), 0, time.Now().Add(260*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(ctx, "events", []byte("now"), 0); err != nil {
		t.Fatal(err)
	}
	if d := receiveTest(t, ctx, c); string(d.Body) != "now" || d.Attempt != 1 {
		t.Fatalf("immediate delivery = %+v", d)
	}
	if d := receiveTest(t, ctx, c); string(d.Body) != "later" || d.Attempt != 1 {
		t.Fatalf("delayed delivery = %+v", d)
	}

	b2, ctx2 := testQueues(t, 4, Subscription{Pipeline: "a", Topic: "events"})
	c2 := subscribeTest(t, b2, "a")
	if err := b2.PublishAt(ctx2, "events", []byte("later-due"), 0, time.Now().Add(300*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := b2.PublishAt(ctx2, "events", []byte("earlier-due"), 0, time.Now().Add(140*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if d := receiveTest(t, ctx2, c2); string(d.Body) != "earlier-due" || d.Attempt != 1 {
		t.Fatalf("earlier due delivery = %+v", d)
	}
	if d := receiveTest(t, ctx2, c2); string(d.Body) != "later-due" || d.Attempt != 1 {
		t.Fatalf("later due delivery = %+v", d)
	}
}

func TestPublishAtFanOutAtomicAndMaxPending(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"}, Subscription{Pipeline: "b", Topic: "events"})
	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TRIGGER reject_delayed_fanout BEFORE INSERT ON goqite
			WHEN new.queue = 'b/events/retry' AND new.body = x'626164'
			BEGIN SELECT raise(ABORT, 'rejected delayed event'); END`)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.PublishAt(ctx, "events", []byte("bad"), 0, time.Now().Add(180*time.Millisecond)); err == nil {
		t.Fatal("expected delayed fan-out failure")
	}
	expectCount(t, b, 0)
	expectQueue(t, b, "a/events", QueueStats{})
	expectQueue(t, b, "b/events", QueueStats{})

	if err := b.do(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DROP TRIGGER reject_delayed_fanout`)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.PublishAt(ctx, "events", []byte("full"), 0, time.Now().Add(180*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(ctx, "events", []byte("blocked"), 0); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("publish over delayed MaxPending = %v", err)
	}
	expectQueue(t, b, "a/events", QueueStats{Delayed: 1})
	expectQueue(t, b, "b/events", QueueStats{Delayed: 1})
}

func TestPublishAtPastIsImmediate(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events"})
	if err := b.PublishAt(ctx, "events", []byte("past"), 0, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	expectQueue(t, b, "a/events", QueueStats{Pending: 1})
	if d := receiveTest(t, ctx, subscribeTest(t, b, "a")); string(d.Body) != "past" || d.Attempt != 1 {
		t.Fatalf("past delivery = %+v", d)
	}
}

func TestPublishAtRecoveryBeforeAndAfterDue(t *testing.T) {
	for _, passDue := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_due", true: "after_due"}[passDue], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "events.db")
			subs := []Subscription{{Pipeline: "a", Topic: "events"}}
			b, err := Open(context.Background(), Options{Path: path, MaxPending: 1, Subscriptions: subs})
			if err != nil {
				t.Fatal(err)
			}
			due := time.Now().Add(220 * time.Millisecond)
			if err := b.PublishAt(context.Background(), "events", []byte("recover"), 0, due); err != nil {
				t.Fatal(err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			if passDue {
				time.Sleep(time.Until(due) + 60*time.Millisecond)
			}
			reopened, err := Open(context.Background(), Options{Path: path, MaxPending: 1, Subscriptions: subs})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := reopened.Close(); err != nil {
					t.Error(err)
				}
			})
			c := subscribeTest(t, reopened, "a")
			if passDue {
				d := receiveTest(t, context.Background(), c)
				if string(d.Body) != "recover" || d.Attempt != 1 {
					t.Fatalf("recovered due delivery = %+v", d)
				}
			} else {
				expectQueue(t, reopened, "a/events", QueueStats{Delayed: 1})
				short, cancel := context.WithDeadline(context.Background(), due.Add(-60*time.Millisecond))
				defer cancel()
				if d, err := c.Receive(short); d != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("recovered Receive before due = %v, %v", d, err)
				}
				d := receiveTest(t, context.Background(), c)
				if string(d.Body) != "recover" || d.Attempt != 1 {
					t.Fatalf("recovered delivery = %+v", d)
				}
			}
		})
	}
}

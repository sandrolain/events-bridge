package broker

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"
)

func makeDeadTestEvent(t *testing.T, ctx context.Context, consumer *Consumer, body string) *Delivery {
	t.Helper()
	publishTest(t, ctx, consumer.broker, body)
	delivery := receiveTest(t, ctx, consumer)
	dead, err := delivery.Nak(ctx)
	if err != nil || !dead {
		t.Fatalf("Nak = %v, %v; want dead event", dead, err)
	}
	return delivery
}

func TestDeadEventsPaginationAndIsolation(t *testing.T) {
	b, ctx := testQueues(t, 10,
		Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1},
		Subscription{Pipeline: "b", Topic: "events", MaxDeliveries: 1})
	aConsumer := subscribeTest(t, b, "a")
	bConsumer := subscribeTest(t, b, "b")

	var wantA []string
	for _, body := range []string{"a1", "a2", "a3"} {
		wantA = append(wantA, string(makeDeadTestEvent(t, ctx, aConsumer, body).ID))
	}
	wantB := string(makeDeadTestEvent(t, ctx, bConsumer, "b1").ID)

	first, err := b.DeadEvents(ctx, "a", "events", 2, 0)
	if err != nil || len(first) != 2 {
		t.Fatalf("first page = %#v, %v", first, err)
	}
	second, err := b.DeadEvents(ctx, "a", "events", 2, 2)
	if err != nil || len(second) != 1 {
		t.Fatalf("second page = %#v, %v", second, err)
	}
	all := append(first, second...)
	seen := make(map[string]bool)
	for _, event := range all {
		if event.Pipeline != "a" || event.Topic != "events" || event.Attempts != 1 || len(event.Body) == 0 || event.Created.IsZero() {
			t.Fatalf("unexpected dead event: %+v", event)
		}
		if seen[event.ID] {
			t.Fatalf("duplicate paginated ID %q", event.ID)
		}
		seen[event.ID] = true
	}
	if len(seen) != len(wantA) {
		t.Fatalf("page IDs = %v, want %v", seen, wantA)
	}
	ordered := append([]DeadEvent(nil), all...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Created.Equal(ordered[j].Created) {
			return ordered[i].ID < ordered[j].ID
		}
		return ordered[i].Created.Before(ordered[j].Created)
	})
	for i := range all {
		if all[i].ID != ordered[i].ID {
			t.Fatalf("events not ordered by created then id: %v", all)
		}
	}
	bEvents, err := b.DeadEvents(ctx, "b", "events", 10, 0)
	if err != nil || len(bEvents) != 1 || bEvents[0].ID != wantB {
		t.Fatalf("b dead events = %#v, %v", bEvents, err)
	}
	if _, err := b.DeadEvents(ctx, "missing", "events", 1, 0); !errors.Is(err, ErrUnknownSubscription) {
		t.Fatalf("unknown subscription = %v", err)
	}
	for _, args := range [][2]int{{0, 0}, {501, 0}, {1, -1}} {
		if _, err := b.DeadEvents(ctx, "a", "events", args[0], args[1]); err == nil {
			t.Fatalf("DeadEvents(%d, %d) succeeded", args[0], args[1])
		}
	}
}

func TestRequeueDead(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1})
	consumer := subscribeTest(t, b, "a")
	dead := makeDeadTestEvent(t, ctx, consumer, "again")
	expectQueue(t, b, "a/events", QueueStats{Dead: 1})
	if err := b.RequeueDead(ctx, "a", "events", string(dead.ID), nil); err != nil {
		t.Fatal(err)
	}
	expectQueue(t, b, "a/events", QueueStats{Pending: 1})
	requeued := receiveTest(t, ctx, consumer)
	if requeued.ID != dead.ID || requeued.Attempt != 1 || string(requeued.Body) != "again" {
		t.Fatalf("requeued delivery = %+v", requeued)
	}
	if err := requeued.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	expectQueue(t, b, "a/events", QueueStats{})
}

func TestRequeueDeadAppliesRewriteInTransaction(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1})
	consumer := subscribeTest(t, b, "a")
	dead := makeDeadTestEvent(t, ctx, consumer, "before")
	rewriteCalls := 0
	rewrite := func(body []byte) []byte {
		rewriteCalls++
		return []byte(string(body) + "-after")
	}
	if err := b.RequeueDead(ctx, "a", "events", string(dead.ID), rewrite); err != nil {
		t.Fatal(err)
	}
	if rewriteCalls != 1 {
		t.Fatalf("rewrite calls = %d, want 1", rewriteCalls)
	}
	requeued := receiveTest(t, ctx, consumer)
	if string(requeued.Body) != "before-after" {
		t.Fatalf("rewritten body = %q", requeued.Body)
	}
}

func TestRequeueDeadFullDoesNotChangeQueue(t *testing.T) {
	b, ctx := testQueues(t, 1, Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1})
	consumer := subscribeTest(t, b, "a")
	dead := makeDeadTestEvent(t, ctx, consumer, "dead")
	publishTest(t, ctx, b, "live")
	if err := b.RequeueDead(ctx, "a", "events", string(dead.ID), nil); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("RequeueDead = %v, want ErrQueueFull", err)
	}
	expectQueue(t, b, "a/events", QueueStats{Pending: 1, Dead: 1})
	items, err := b.DeadEvents(ctx, "a", "events", 10, 0)
	if err != nil || len(items) != 1 || items[0].ID != string(dead.ID) {
		t.Fatalf("dead events after failed requeue = %#v, %v", items, err)
	}
	delivery := receiveTest(t, ctx, consumer)
	if string(delivery.Body) != "live" {
		t.Fatalf("live delivery changed: %+v", delivery)
	}
}

func TestDeleteDeadAndNotFound(t *testing.T) {
	b, ctx := testQueues(t, 2, Subscription{Pipeline: "a", Topic: "events", MaxDeliveries: 1})
	consumer := subscribeTest(t, b, "a")
	dead := makeDeadTestEvent(t, ctx, consumer, "dead")
	if err := b.DeleteDead(ctx, "a", "events", string(dead.ID)); err != nil {
		t.Fatal(err)
	}
	expectQueue(t, b, "a/events", QueueStats{})
	if err := b.DeleteDead(ctx, "a", "events", string(dead.ID)); !errors.Is(err, ErrDeadEventNotFound) {
		t.Fatalf("delete missing dead event = %v", err)
	}
	if err := b.RequeueDead(ctx, "a", "events", "unknown", nil); !errors.Is(err, ErrDeadEventNotFound) {
		t.Fatalf("requeue unknown = %v", err)
	}
	publishTest(t, ctx, b, "live")
	live := receiveTest(t, ctx, consumer)
	if err := b.DeleteDead(ctx, "a", "events", string(live.ID)); !errors.Is(err, ErrDeadEventNotFound) {
		t.Fatalf("delete live event = %v", err)
	}
	if err := b.RequeueDead(ctx, "a", "events", string(live.ID), nil); !errors.Is(err, ErrDeadEventNotFound) {
		t.Fatalf("requeue live event = %v", err)
	}
}

func TestDeadEventsPersistAfterReopenAndClosed(t *testing.T) {
	path := t.TempDir() + "/dead.db"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := openTestBroker(t, Options{Path: path, Subscriptions: []Subscription{{Pipeline: "a", Topic: "events", MaxDeliveries: 1}}})
	dead := makeDeadTestEvent(t, ctx, subscribeTest(t, b, "a"), "persisted")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DeadEvents(ctx, "a", "events", 10, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("DeadEvents after close = %v", err)
	}
	if err := b.RequeueDead(ctx, "a", "events", string(dead.ID), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("RequeueDead after close = %v", err)
	}
	if err := b.DeleteDead(ctx, "a", "events", string(dead.ID)); !errors.Is(err, ErrClosed) {
		t.Fatalf("DeleteDead after close = %v", err)
	}

	reopened := openTestBroker(t, Options{Path: path, Subscriptions: []Subscription{{Pipeline: "a", Topic: "events", MaxDeliveries: 1}}})
	items, err := reopened.DeadEvents(ctx, "a", "events", 10, 0)
	if err != nil || len(items) != 1 || items[0].ID != string(dead.ID) || string(items[0].Body) != "persisted" || items[0].Attempts != 1 {
		t.Fatalf("persisted dead event = %#v, %v", items, err)
	}
	expectQueue(t, reopened, "a/events", QueueStats{Dead: 1})
}

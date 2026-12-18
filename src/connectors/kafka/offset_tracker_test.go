package main

import (
	"errors"
	"sync"
	"testing"

	"github.com/segmentio/kafka-go"
)

func trackedMessage(offset int64) kafka.Message {
	return kafka.Message{Topic: "topic", Partition: 2, Offset: offset}
}

func TestOffsetTracker(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *offsetTracker, func(kafka.Message) error)
		want  []int64
	}{
		{"out of order", func(t *testing.T, tr *offsetTracker, commit func(kafka.Message) error) {
			a := tr.fetched(trackedMessage(1))
			b := tr.fetched(trackedMessage(2))
			if err := tr.ack(b, commit); err != nil {
				t.Fatal(err)
			}
			if err := tr.ack(a, commit); err != nil {
				t.Fatal(err)
			}
		}, []int64{2}},
		{"gaps", func(t *testing.T, tr *offsetTracker, commit func(kafka.Message) error) {
			a := tr.fetched(trackedMessage(2))
			b := tr.fetched(trackedMessage(9))
			_ = tr.ack(a, commit)
			_ = tr.ack(b, commit)
		}, []int64{2, 9}},
		{"blocked", func(t *testing.T, tr *offsetTracker, commit func(kafka.Message) error) {
			a := tr.fetched(trackedMessage(1))
			b := tr.fetched(trackedMessage(2))
			c := tr.fetched(trackedMessage(3))
			tr.nak(b)
			_ = tr.ack(c, commit)
			_ = tr.ack(a, commit)
		}, []int64{1}},
		{"reset and stale", func(t *testing.T, tr *offsetTracker, commit func(kafka.Message) error) {
			stale := tr.fetched(trackedMessage(5))
			reset := tr.fetched(trackedMessage(5))
			fresh := tr.fetched(trackedMessage(6))
			_ = tr.ack(stale, commit)
			_ = tr.ack(reset, commit)
			_ = tr.ack(fresh, commit)
		}, []int64{5, 6}},
		{"commit failure retry", func(t *testing.T, tr *offsetTracker, commit func(kafka.Message) error) {
			a := tr.fetched(trackedMessage(1))
			_ = tr.ack(a, commit)
			_ = tr.ack(a, commit)
		}, []int64{1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newOffsetTracker()
			var got []int64
			fail := true
			commit := func(m kafka.Message) error {
				got = append(got, m.Offset)
				if tc.name == "commit failure retry" && fail {
					fail = false
					return errors.New("commit")
				}
				return nil
			}
			tc.setup(t, tr, commit)
			if len(got) != len(tc.want) {
				t.Fatalf("commits %v want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("commits %v want %v", got, tc.want)
				}
			}
		})
	}
}

func TestOffsetTrackerConcurrentAcks(t *testing.T) {
	tr := newOffsetTracker()
	const n = 100
	entries := make([]*trackedOffset, n)
	for i := range entries {
		entries[i] = tr.fetched(trackedMessage(int64(i + 1)))
	}
	var mu sync.Mutex
	var last int64
	var wg sync.WaitGroup
	for i := n - 1; i >= 0; i-- {
		wg.Add(1)
		go func(e *trackedOffset) {
			defer wg.Done()
			if err := tr.ack(e, func(m kafka.Message) error {
				mu.Lock()
				defer mu.Unlock()
				if m.Offset < last {
					t.Errorf("commit moved backwards %d < %d", m.Offset, last)
				}
				last = m.Offset
				return nil
			}); err != nil {
				t.Error(err)
			}
		}(entries[i])
	}
	wg.Wait()
	if last != n {
		t.Fatalf("last commit %d", last)
	}
}

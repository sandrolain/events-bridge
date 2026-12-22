package bridge

import (
	"crypto/sha256"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDedupStoreLifecycle(t *testing.T) {
	now := time.Unix(1000, 0)
	s := newDedupStore(time.Minute, 2)
	s.now = func() time.Time { return now }
	a, b, c := sha256.Sum256([]byte("a")), sha256.Sum256([]byte("b")), sha256.Sum256([]byte("c"))
	want := func(key dedupKey, expected claimResult) {
		t.Helper()
		if got := s.claim(key); got != expected {
			t.Fatalf("claim = %d, want %d", got, expected)
		}
	}
	want(a, claimAccepted)
	want(a, claimPending)
	s.release(a)
	want(a, claimAccepted)
	s.confirm(a)
	s.release(a) // a done key is not released
	want(a, claimDone)
	want(b, claimAccepted)
	want(c, claimFull)
	now = now.Add(59 * time.Second)
	want(a, claimDone)
	now = now.Add(time.Second)
	want(c, claimAccepted) // a expired and was reclaimed
	want(b, claimPending)  // a pending key never expires
	now = now.Add(24 * time.Hour)
	want(b, claimPending)
}

func TestDedupStoreConcurrentClaims(t *testing.T) {
	s := newDedupStore(time.Minute, 10)
	key := sha256.Sum256([]byte("k"))
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if s.claim(key) == claimAccepted {
				accepted.Add(1)
			}
		})
	}
	wg.Wait()
	if got := accepted.Load(); got != 1 {
		t.Fatalf("accepted claims = %d, want 1", got)
	}
}

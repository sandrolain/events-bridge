package bridge

import (
	"container/list"
	"crypto/sha256"
	"sync"
	"time"
)

type claimResult int

const (
	claimAccepted claimResult = iota
	claimDone                 // already processed
	claimPending              // being processed now
	claimFull                 // no room for another live key
)

type dedupKey [sha256.Size]byte

type doneKey struct {
	key     dedupKey
	expires time.Time
}

// dedupStore keeps claimed keys in memory. A pending key never expires; a done key lives for ttl.
// The ttl is constant, so done keys expire in completion order and reclaiming them is amortized
// constant time.
type dedupStore struct {
	mu      sync.Mutex
	ttl     time.Duration
	maxKeys int
	now     func() time.Time
	keys    map[dedupKey]*list.Element // nil element while pending
	done    *list.List                 // of doneKey, oldest first
}

func newDedupStore(ttl time.Duration, maxKeys int) *dedupStore {
	return &dedupStore{ttl: ttl, maxKeys: maxKeys, now: time.Now, keys: make(map[dedupKey]*list.Element), done: list.New()}
}

func (s *dedupStore) claim(key dedupKey) claimResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for front := s.done.Front(); front != nil; front = s.done.Front() {
		entry, ok := front.Value.(doneKey)
		if ok && now.Before(entry.expires) {
			break
		}
		s.done.Remove(front)
		delete(s.keys, entry.key)
	}
	if element, ok := s.keys[key]; ok {
		if element == nil {
			return claimPending
		}
		return claimDone
	}
	if len(s.keys) >= s.maxKeys {
		return claimFull
	}
	s.keys[key] = nil
	return claimAccepted
}

// confirm moves a pending key to done.
func (s *dedupStore) confirm(key dedupKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if element, ok := s.keys[key]; ok && element == nil {
		s.keys[key] = s.done.PushBack(doneKey{key: key, expires: s.now().Add(s.ttl)})
	}
}

// release forgets a pending key, so the event can be processed again.
func (s *dedupStore) release(key dedupKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if element, ok := s.keys[key]; ok && element == nil {
		delete(s.keys, key)
	}
}

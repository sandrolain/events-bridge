package main

import (
	"sync"

	"github.com/segmentio/kafka-go"
)

// offsetTracker stores fetched messages in delivery order; Kafka offsets can have gaps.
type offsetTracker struct {
	mu         sync.Mutex
	partitions map[partitionKey]*partitionProgress
}

type partitionKey struct {
	topic     string
	partition int
}

type trackedOffset struct {
	msg        kafka.Message
	generation uint64
	completed  bool
}

type partitionProgress struct {
	entries     []*trackedOffset
	lastFetched int64
	generation  uint64
	blocked     bool
	fetchedAny  bool
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{partitions: make(map[partitionKey]*partitionProgress)}
}

func (t *offsetTracker) fetched(msg kafka.Message) *trackedOffset {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := partitionKey{msg.Topic, msg.Partition}
	p := t.partitions[key]
	if p == nil {
		p = &partitionProgress{}
		t.partitions[key] = p
	} else if p.fetchedAny && msg.Offset <= p.lastFetched {
		p.entries = nil
		p.blocked = false
		p.generation++
	}
	p.lastFetched = msg.Offset
	p.fetchedAny = true
	e := &trackedOffset{msg: kafka.Message{Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset}, generation: p.generation}
	if !p.blocked {
		p.entries = append(p.entries, e)
	}
	return e
}

func (t *offsetTracker) ack(e *trackedOffset, commit func(kafka.Message) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partitions[partitionKey{e.msg.Topic, e.msg.Partition}]
	if p == nil || e.generation != p.generation {
		return nil
	}
	e.completed = true
	return t.commitReady(p, commit)
}

func (t *offsetTracker) nak(e *trackedOffset) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.partitions[partitionKey{e.msg.Topic, e.msg.Partition}]
	if p != nil && e.generation == p.generation {
		p.blocked = true
		for i, entry := range p.entries {
			if entry == e {
				p.entries = p.entries[:i+1]
				break
			}
		}
	}
}

func (t *offsetTracker) commitReady(p *partitionProgress, commit func(kafka.Message) error) error {
	count := 0
	for count < len(p.entries) && p.entries[count].completed {
		count++
	}
	if count == 0 {
		return nil
	}
	if err := commit(p.entries[count-1].msg); err != nil {
		return err
	}
	p.entries = append([]*trackedOffset(nil), p.entries[count:]...)
	return nil
}

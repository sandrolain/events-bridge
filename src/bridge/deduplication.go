package bridge

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

// mongoFallbackID is the constant the MongoDB source returns for a change event without an ID.
const mongoFallbackID = "mongodb-event"

// deduplication holds the claimed keys and which in-flight message owns each of them.
type deduplication struct {
	metadata string
	store    *dedupStore
	mu       sync.Mutex
	claims   map[*message.RunnerMessage]dedupKey
	released bool
}

// settle confirms the message's claim when its effects are complete, and releases it otherwise.
// It is nil-safe and does nothing for a message without a claim.
func (d *deduplication) settle(msg *message.RunnerMessage, processed bool) {
	if d == nil || msg == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	key, ok := d.claims[msg]
	if !ok {
		return
	}
	delete(d.claims, msg)
	if processed {
		d.store.confirm(key)
		return
	}
	d.store.release(key)
}

func (b *EventsBridge) initializeDeduplication() error {
	cfg := b.cfg.Deduplication
	if cfg == nil {
		return nil
	}
	if err := cfg.Normalize(); err != nil {
		return err
	}
	if cfg.Metadata == "" {
		if _, ok := b.source.(connectors.StableEventIDSource); !ok {
			return fmt.Errorf("source %q has no event ID usable for deduplication: set deduplication.metadata", b.cfg.Source.Type)
		}
	}
	if b.dedup == nil {
		b.dedup = &deduplication{store: newDedupStore(cfg.TTL, cfg.MaxKeys)}
	}
	b.dedup.metadata = cfg.Metadata
	return nil
}

func (d *deduplication) releasePending() {
	if d == nil || d.store == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.released = true
	for _, key := range d.claims {
		d.store.release(key)
	}
	clear(d.claims)
}

// claim records ownership before shutdown can release the generation's pending keys.
func (d *deduplication) claim(msg *message.RunnerMessage, key dedupKey) (claimResult, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.released {
		return claimPending, false
	}
	result := d.store.claim(key)
	if result == claimAccepted {
		if d.claims == nil {
			d.claims = make(map[*message.RunnerMessage]dedupKey)
		}
		d.claims[msg] = key
	}
	return result, true
}

// eventKey returns the hashed key of the event, or false when the event has none.
func (b *EventsBridge) eventKey(msg *message.RunnerMessage) (dedupKey, bool, error) {
	var value []byte
	if b.dedup.metadata == "" {
		value = msg.GetID()
		if b.cfg.Source.Type == "mongodb" && string(value) == mongoFallbackID {
			value = nil
		}
	} else {
		metadata, err := msg.GetAllMetadata()
		if err != nil {
			return dedupKey{}, false, fmt.Errorf("failed to read the deduplication key: %w", err)
		}
		value = []byte(metadata[b.dedup.metadata])
	}
	if len(value) == 0 {
		return dedupKey{}, false, nil
	}
	return sha256.Sum256(value), true, nil
}

// claimEvent reports whether the message must be processed. A copy of a processed event is
// acknowledged, and a copy of an event in flight, or an event that cannot be recorded, is rejected.
func (b *EventsBridge) claimEvent(msg *message.RunnerMessage) bool {
	if b.dedup == nil {
		return true
	}
	key, found, err := b.eventKey(msg)
	if err != nil {
		b.handleErrorOutcome(msg, err, pipelineFailed, "deduplicate")
		return false
	}
	if !found {
		b.deduplicationOutcome(telemetry.DeduplicationNoKey)
		b.logger.Warn("event has no deduplication key; processing it without deduplication")
		return true
	}
	result, active := b.dedup.claim(msg, key)
	if !active {
		b.recordUnsettledOutcome(msg, pipelineCancelledBeforeAdmission)
		return false
	}
	switch result {
	case claimAccepted:
		return true
	case claimDone:
		b.deduplicationOutcome(telemetry.DeduplicationDuplicate)
		b.handleSuccessOutcome(msg, pipelineFiltered, false, "duplicate event skipped")
	case claimPending:
		b.deduplicationOutcome(telemetry.DeduplicationInFlight)
		b.handleErrorOutcome(msg, errors.New("a copy of this event is being processed"), pipelineFailed, "deduplicate")
	case claimFull:
		b.deduplicationOutcome(telemetry.DeduplicationFull)
		b.handleErrorOutcome(msg, errors.New("deduplication store is full"), pipelineFailed, "deduplicate")
	}
	return false
}

func (b *EventsBridge) deduplicationOutcome(outcome string) {
	if o, ok := b.observer().(telemetry.DeduplicationObserver); ok {
		o.DeduplicationOutcome(outcome)
	}
}

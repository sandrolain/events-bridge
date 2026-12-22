package connectors

// StableEventIDSource is optionally implemented by sources whose message GetID identifies an
// event and stays the same when that event is delivered again. An empty ID means the event has
// none. Deduplication without a metadata key requires it.
type StableEventIDSource interface {
	StableEventID()
}

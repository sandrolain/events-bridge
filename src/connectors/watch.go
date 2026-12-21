package connectors

import (
	"context"
	"errors"
	"time"
)

// RevisionWatcher is optionally implemented by build sources that watch their own revision.
// WatchRevisions blocks until ctx ends. It calls onChange for revisions that differ from the
// last successfully handled revision, and retries failed callbacks on subsequent checks.
// It calls onError for failed revision checks and callbacks while the context is active.
type RevisionWatcher interface {
	WatchRevisions(ctx context.Context, interval time.Duration, onChange func(revision string) error, onError func(error)) error
}

// PollRevisions implements RevisionWatcher for any RevisionProvider. It checks the revision on every
// tick, including once at start, and records a revision only after onChange succeeds.
func PollRevisions(ctx context.Context, provider RevisionProvider, interval time.Duration, onChange func(revision string) error, onError func(error)) error {
	if interval <= 0 {
		return errors.New("poll interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	last := ""
	check := func() {
		revision, err := provider.Revision(ctx)
		if err != nil {
			if ctx.Err() == nil && onError != nil {
				onError(err)
			}
			return
		}
		if revision != last {
			if err := onChange(revision); err != nil {
				if ctx.Err() == nil && onError != nil {
					onError(err)
				}
				return
			}
			last = revision
		}
	}

	check()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			check()
		}
	}
}

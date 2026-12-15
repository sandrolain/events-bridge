package connectors

import (
	"context"
	"errors"
	"time"
)

// RevisionWatcher is optionally implemented by build sources that watch their own revision.
// WatchRevisions blocks until ctx ends. It calls onChange for each distinct revision it observes,
// and onError for each failed check, which does not stop the watch.
type RevisionWatcher interface {
	WatchRevisions(ctx context.Context, interval time.Duration, onChange func(revision string), onError func(error)) error
}

// PollRevisions implements RevisionWatcher for any RevisionProvider. It checks the revision on every
// tick, including once at start, and reports each change.
func PollRevisions(ctx context.Context, provider RevisionProvider, interval time.Duration, onChange func(revision string), onError func(error)) error {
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
			last = revision
			onChange(revision)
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

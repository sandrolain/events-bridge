package telemetry

import "context"

type boundaryObserverContextKey struct{}

func WithBoundaryObserver(ctx context.Context, observer BoundaryObserver) context.Context {
	if observer == nil {
		return ctx
	}
	return context.WithValue(ctx, boundaryObserverContextKey{}, observer)
}

func RecordPublication(ctx context.Context, outcome string) {
	observer, ok := ctx.Value(boundaryObserverContextKey{}).(BoundaryObserver)
	if !ok || observer == nil {
		return
	}
	observer.Publication(outcome)
}

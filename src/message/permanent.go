package message

import "errors"

// permanentError marks a runner failure that retrying cannot fix. It wraps the original error.
type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }

func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as permanent so the bridge stops retrying the runner call. The marker is
// recognised through errors.As, so it survives wrapping and crosses the connector plugin boundary.
// Permanent(nil) returns nil. The error text is unchanged.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err carries the permanent marker from Permanent.
func IsPermanent(err error) bool {
	var marked *permanentError
	return errors.As(err, &marked)
}

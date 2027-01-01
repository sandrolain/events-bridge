package message

import (
	"errors"
	"time"
)

type retryAfterError struct {
	err   error
	delay time.Duration
}

func (e *retryAfterError) Error() string { return e.err.Error() }

func (e *retryAfterError) Unwrap() error { return e.err }

// RetryAfter marks err with a suggested delay before retrying. The error text is unchanged.
func RetryAfter(err error, delay time.Duration) error {
	if err == nil || delay <= 0 {
		return err
	}
	return &retryAfterError{err: err, delay: delay}
}

// RetryAfterDelay reports the retry delay carried by err, including through wrapped errors.
func RetryAfterDelay(err error) (time.Duration, bool) {
	var marked *retryAfterError
	if !errors.As(err, &marked) {
		return 0, false
	}
	return marked.delay, true
}

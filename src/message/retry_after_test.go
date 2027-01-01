package message

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestRetryAfter(t *testing.T) {
	if RetryAfter(nil, time.Second) != nil {
		t.Fatal("RetryAfter(nil) != nil")
	}
	original := errors.New("failure")
	if got := RetryAfter(original, 0); got != original {
		t.Fatalf("RetryAfter with zero delay = %v, want original error", got)
	}
	if got := RetryAfter(original, -time.Second); got != original {
		t.Fatalf("RetryAfter with negative delay = %v, want original error", got)
	}
	marked := RetryAfter(original, 3*time.Second)
	if marked.Error() != original.Error() {
		t.Fatalf("error text = %q, want %q", marked.Error(), original.Error())
	}
	delay, ok := RetryAfterDelay(fmt.Errorf("outer: %w", marked))
	if !ok || delay != 3*time.Second {
		t.Fatalf("RetryAfterDelay() = (%s, %t), want (3s, true)", delay, ok)
	}
	if delay, ok := RetryAfterDelay(original); ok || delay != 0 {
		t.Fatalf("RetryAfterDelay(unmarked) = (%s, %t), want (0, false)", delay, ok)
	}
}

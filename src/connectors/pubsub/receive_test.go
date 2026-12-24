package main

import (
	"testing"

	"cloud.google.com/go/pubsub/v2"
)

func TestLimitOutstandingAppliesMaxMessages(t *testing.T) {
	sub := &pubsub.Subscriber{}
	limitOutstanding(sub, 25)
	if got := sub.ReceiveSettings.MaxOutstandingMessages; got != 25 {
		t.Fatalf("MaxOutstandingMessages = %d, want 25", got)
	}
}

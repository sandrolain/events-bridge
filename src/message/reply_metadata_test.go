package message_test

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
)

func TestReplyMetadataReturnsOnlyRunnerReplyChanges(t *testing.T) {
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{
		"reply.token":   "from-client",
		"reply.keep":    "unchanged",
		"authorization": "Bearer secret",
	}))
	msg.MergeMetadata(map[string]string{
		"reply.keep":    "changed by runner",
		"reply.new":     "value",
		"docker.output": "internal",
	})

	got, err := msg.ReplyMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["keep"] != "changed by runner" || got["new"] != "value" {
		t.Fatalf("ReplyMetadata() = %v, want only runner-set reply.keep and reply.new without prefix", got)
	}
	if _, ok := got["token"]; ok {
		t.Fatal("client-supplied reply.token must not be replied")
	}
}

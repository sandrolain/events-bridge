package main

import (
	"testing"

	coapcodes "github.com/plgd-dev/go-coap/v3/message/codes"
)

func TestCoAPCodeForNeutralReplyStatus(t *testing.T) {
	for status, want := range map[string]coapcodes.Code{
		"201": coapcodes.Content,
		"204": coapcodes.Changed,
		"404": coapcodes.BadRequest,
		"503": coapcodes.InternalServerError,
	} {
		got, err := coapCodeForReply(map[string]string{"status": status})
		if err != nil || got != want {
			t.Fatalf("status %s -> %v (%v), want %v", status, got, err, want)
		}
	}
	if got, err := coapCodeForReply(nil); err != nil || got != coapcodes.Content {
		t.Fatalf("no status -> %v (%v), want Content", got, err)
	}
}

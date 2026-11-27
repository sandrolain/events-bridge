package main

import (
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
)

func TestRecordDispositionIdempotency(t *testing.T) {
	id := []byte("record-disposition-test")
	if err := recordDisposition(id, true); err != nil {
		t.Fatalf("first ACK returned error: %v", err)
	}
	if err := recordDisposition(id, true); err != nil {
		t.Fatalf("repeated ACK returned error: %v", err)
	}
	if err := recordDisposition(id, false); err == nil {
		t.Fatal("conflicting NAK succeeded")
	}
}

func TestVerifyReply(t *testing.T) {
	tests := []struct {
		name     string
		known    bool
		expected bool
		verified bool
		reply    *proto.ReplyData
		wantErr  bool
	}{
		{name: "expected absent reply", known: true},
		{
			name:     "expected reply",
			known:    true,
			expected: true,
			reply: &proto.ReplyData{
				Data:     []byte("processed"),
				Metadata: map[string]string{"processed": "true"},
			},
		},
		{name: "missing expected reply", known: true, expected: true, wantErr: true},
		{
			name:     "invalid reply",
			known:    true,
			expected: true,
			reply:    &proto.ReplyData{Data: []byte("wrong")},
			wantErr:  true,
		},
		{
			name:    "unexpected reply",
			known:   true,
			reply:   &proto.ReplyData{Data: []byte("unexpected")},
			wantErr: true,
		},
		{name: "unknown UUID", wantErr: true},
		{
			name:     "already verified reply",
			known:    true,
			expected: true,
			verified: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := []byte("verify-reply-" + tt.name)
			key := string(id)
			settlementMu.Lock()
			if tt.known {
				replyExpectedByID[key] = tt.expected
			} else {
				delete(replyExpectedByID, key)
			}
			if tt.verified {
				replyVerifiedByID[key] = true
			} else {
				delete(replyVerifiedByID, key)
			}
			settlementMu.Unlock()

			err := verifyReply(&proto.AckReq{Uuid: id, Reply: tt.reply})
			if (err != nil) != tt.wantErr {
				t.Fatalf("verifyReply error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

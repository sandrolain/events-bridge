package main

import (
	"context"
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

func TestPGSQLSourceConfigAndSettlementBehavior(t *testing.T) {
	if _, err := NewSource(map[string]any{}); err == nil {
		t.Fatal("source accepted wrong config type")
	}
	if _, err := NewSource(&SourceConfig{ConnString: "postgres://localhost/db", Table: "bad;drop", StrictValidation: true}); err == nil {
		t.Fatal("unsafe table accepted")
	}
	source, err := NewSource(&SourceConfig{ConnString: "postgres://localhost/db", Table: "events", StrictValidation: true})
	if err != nil {
		t.Fatal(err)
	}
	if source.(interface {
		SettlementCapabilities() connectors.SettlementCapabilities
	}).SettlementCapabilities().Ack {
		t.Fatal("notification source advertises settlement")
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", string(make([]byte, 64)), "has-dash"} {
		if err := validateIdentifier(name, true); err == nil {
			t.Fatalf("strict validation accepted %q", name)
		}
	}
	if err := validateIdentifier("with-dash", false); err != nil {
		t.Fatalf("permissive identifier rejected: %v", err)
	}
}

func TestPGSQLRunnerRejectsInvalidMessageBeforeDatabaseUse(t *testing.T) {
	runner := &PGSQLRunner{cfg: &RunnerConfig{Table: "events"}}
	for _, body := range [][]byte{nil, []byte("{"), []byte("[]"), []byte(`"scalar"`)} {
		msg := message.NewRunnerMessage(&mockSourceMessage{data: body})
		if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err == nil {
			t.Fatalf("accepted message body %q", body)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	msg := message.NewRunnerMessage(&mockSourceMessage{data: []byte(`{}`)})
	if err := runner.Process(ctx, message.NewRunnerInput(msg)); err == nil {
		t.Fatal("accepted canceled context")
	}
	if err := runner.Close(); err != nil {
		t.Fatal(err)
	}
}

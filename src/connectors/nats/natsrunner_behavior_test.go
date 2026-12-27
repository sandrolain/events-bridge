package main

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/sandrolain/events-bridge/src/message"
)

func TestNATSRunnerJetStreamAndKVSetModes(t *testing.T) {
	address := startNATSJetStreamServer(t)
	conn, err := nats.Connect(address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "events", Subjects: []string{"events.*"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "runner-state"}); err != nil {
		t.Fatal(err)
	}

	jetStreamRunner, err := NewRunner(&RunnerConfig{Address: address, Subject: "events.default", Mode: modeJetStream, Stream: "events", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer jetStreamRunner.Close()
	inputMessage := message.NewRunnerMessage(&testSrcMsg{data: []byte("event-body"), meta: map[string]string{"route": "events.actual"}})
	inputMessage.AddMetadata("route", "events.actual")
	input := message.NewRunnerInput(inputMessage)
	jetStreamRunner.(*NATSRunner).cfg.SubjectFromMetadataKey = "route"
	if err := jetStreamRunner.Process(ctx, input); err != nil {
		t.Fatalf("JetStream Process: %v", err)
	}
	stream, err := js.Stream(ctx, "events")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := stream.GetMsg(ctx, 1)
	if err != nil || stored.Subject != "events.actual" || string(stored.Data) != "event-body" {
		t.Fatalf("JetStream message = %#v, %v; want routed event-body", stored, err)
	}

	kvRunner, err := NewRunner(&RunnerConfig{Address: address, Subject: "unused", Mode: modeKVSet, KVBucket: "runner-state", KVKey: "default", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer kvRunner.Close()
	kvRunner.(*NATSRunner).cfg.KVKeyFromMetadataKey = "state-key"
	inputMessage = message.NewRunnerMessage(&testSrcMsg{data: []byte("state-value"), meta: map[string]string{"state-key": "key.from.event"}})
	inputMessage.AddMetadata("state-key", "key.from.event")
	if err := kvRunner.Process(ctx, message.NewRunnerInput(inputMessage)); err != nil {
		t.Fatalf("KV Process: %v", err)
	}
	bucket, err := js.KeyValue(ctx, "runner-state")
	if err != nil {
		t.Fatal(err)
	}
	entry, err := bucket.Get(ctx, "key.from.event")
	if err != nil || string(entry.Value()) != "state-value" {
		t.Fatalf("KV entry = %v, %v; want state-value", entry, err)
	}
}

func TestNATSRunnerTracePropagationCapabilityByMode(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want bool
	}{{mode: modePublish, want: true}, {mode: modeJetStream, want: true}, {mode: modeKVSet, want: false}} {
		runner := &NATSRunner{cfg: &RunnerConfig{Mode: tc.mode}}
		if got := runner.TracePropagationSupported(); got != tc.want {
			t.Errorf("TracePropagationSupported(%q) = %t; want %t", tc.mode, got, tc.want)
		}
	}
}

func TestNATSKVWatchPublishesKeyChangesAsSourceMessages(t *testing.T) {
	address := startNATSJetStreamServer(t)
	conn, err := nats.Connect(address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bucket, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "watched-state"})
	if err != nil {
		t.Fatal(err)
	}

	source, err := NewSource(&SourceConfig{Address: address, Mode: "kv-watch", KVBucket: "watched-state", KVKeys: []string{"account"}})
	if err != nil {
		t.Fatal(err)
	}
	messages, err := source.Produce(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := bucket.Put(ctx, "account", []byte("active")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-messages:
		data, err := got.GetData()
		if err != nil || string(data) != "active" {
			t.Fatalf("watched value = %q, %v; want active", data, err)
		}
		metadata, err := got.GetMetadata()
		if err != nil || metadata["key"] != "account" || metadata["bucket"] != "watched-state" || metadata["operation"] != "KeyValuePutOp" {
			t.Fatalf("watched metadata = %#v, %v", metadata, err)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for KV change: %v", ctx.Err())
	}
}

func TestNATSSourceExtractMetadataOmitsTraceHeaders(t *testing.T) {
	source := &NATSSource{cfg: &SourceConfig{}}
	headers := nats.Header{}
	headers.Add("X-Request", "first")
	headers.Add("X-Request", "second")
	headers.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	got := source.extractMetadata(&nats.Msg{Subject: "events.created", Header: headers})
	if got["subject"] != "events.created" || got["X-Request"] != "first, second" {
		t.Fatalf("message metadata = %#v", got)
	}
	if _, ok := got["traceparent"]; ok {
		t.Fatalf("traceparent leaked into application metadata: %#v", got)
	}
}

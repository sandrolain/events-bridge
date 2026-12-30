package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/sandrolain/events-bridge/src/message"
)

func TestPubSubRunnerPublishesPayloadAttributesAndEnforcesLimits(t *testing.T) {
	server := pstest.NewServer()
	defer server.Close()
	t.Setenv("PUBSUB_EMULATOR_HOST", server.Addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admin, err := pubsub.NewClient(ctx, rebuildProject)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	topicName := "projects/" + rebuildProject + "/topics/runner-behavior"
	if _, err := admin.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(&RunnerConfig{ProjectID: rebuildProject, Topic: "runner-behavior", MaxMessageBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	input := message.NewRunnerMessage(&pubsubRebuildSourceMsg{data: []byte("event-body")})
	input.SetMetadata(map[string]string{"tenant": "north"})
	if err := runner.Process(ctx, message.NewRunnerInput(input)); err != nil {
		t.Fatalf("Process() returned %v", err)
	}
	messages := server.Messages()
	if len(messages) != 1 || string(messages[0].Data) != "event-body" || messages[0].Attributes["tenant"] != "north" {
		t.Fatalf("published messages = %+v; want payload and tenant attribute", messages)
	}

	limited, err := NewRunner(&RunnerConfig{ProjectID: rebuildProject, Topic: "runner-behavior", MaxMessageBytes: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer limited.Close()
	if err := limited.Process(ctx, message.NewRunnerInput(input)); err == nil || !strings.Contains(err.Error(), "exceeds maximum") {
		t.Fatalf("oversized Process() error = %v; want size rejection", err)
	}
	canceled, cancelCall := context.WithCancel(ctx)
	cancelCall()
	if err := runner.Process(canceled, message.NewRunnerInput(input)); err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("canceled Process() error = %v; want context cancellation", err)
	}
}

func TestPubSubRunnerOmitsCredentialAttributes(t *testing.T) {
	server := pstest.NewServer()
	defer server.Close()
	t.Setenv("PUBSUB_EMULATOR_HOST", server.Addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admin, err := pubsub.NewClient(ctx, rebuildProject)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	topicName := "projects/" + rebuildProject + "/topics/runner-credentials"
	if _, err := admin.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(&RunnerConfig{ProjectID: rebuildProject, Topic: "runner-credentials"})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()
	input := message.NewRunnerMessage(&pubsubRebuildSourceMsg{data: []byte("event-body")})
	input.SetMetadata(map[string]string{"Authorization": "Bearer caller-secret", "cookie": "session=caller-secret", "tenant": "north"})
	if err := runner.Process(ctx, message.NewRunnerInput(input)); err != nil {
		t.Fatalf("Process() returned %v", err)
	}
	messages := server.Messages()
	if len(messages) != 1 {
		t.Fatalf("published %d messages; want 1", len(messages))
	}
	attributes := messages[0].Attributes
	if _, ok := attributes["Authorization"]; ok {
		t.Errorf("attributes contain Authorization: %v", attributes)
	}
	if _, ok := attributes["cookie"]; ok {
		t.Errorf("attributes contain cookie: %v", attributes)
	}
	if attributes["tenant"] != "north" {
		t.Errorf("tenant attribute = %q; want north", attributes["tenant"])
	}
}

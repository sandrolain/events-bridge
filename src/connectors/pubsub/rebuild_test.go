package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/sandrolain/events-bridge/src/message"
	"google.golang.org/protobuf/types/known/durationpb"
)

const rebuildProject = "rebuild-test-project"

func TestPubSubSourceBuildCloseRebuild(t *testing.T) {
	server := pstest.NewServer()
	defer server.Close()
	t.Setenv("PUBSUB_EMULATOR_HOST", server.Addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admin, err := pubsub.NewClient(ctx, rebuildProject)
	if err != nil {
		t.Fatalf("create admin client: %v", err)
	}
	defer admin.Close()
	topicName := fmt.Sprintf("projects/%s/topics/rebuild-source-topic", rebuildProject)
	if _, err := admin.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	subscriptionName := fmt.Sprintf("projects/%s/subscriptions/rebuild-source-subscription", rebuildProject)
	if _, err := admin.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: subscriptionName, Topic: topicName, AckDeadlineSeconds: 10,
		MessageRetentionDuration: durationpb.New(time.Hour),
	}); err != nil {
		t.Fatalf("create subscription: %v", err)
	}

	cfg := &SourceConfig{ProjectID: rebuildProject, Topic: "rebuild-source-topic", Subscription: "rebuild-source-subscription", MaxMessages: 1}
	for cycle := 1; cycle <= 2; cycle++ {
		source, err := NewSource(&SourceConfig{
			ProjectID: cfg.ProjectID, Topic: cfg.Topic, Subscription: cfg.Subscription, MaxMessages: cfg.MaxMessages,
		})
		if err != nil {
			t.Fatalf("cycle %d construct source: %v", cycle, err)
		}
		ch, err := source.(*PubSubSource).Produce(ctx, 1)
		if err != nil {
			t.Fatalf("cycle %d produce: %v", cycle, err)
		}
		payload := []byte(fmt.Sprintf("source-cycle-%d", cycle))
		server.Publish(topicName, payload, nil)
		select {
		case got := <-ch:
			data, err := got.GetData()
			if err != nil || string(data) != string(payload) {
				t.Fatalf("cycle %d received %q, want %q (err %v)", cycle, data, payload, err)
			}
			if err := got.Ack(nil); err != nil {
				t.Fatalf("cycle %d ack: %v", cycle, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("cycle %d timed out waiting for source message", cycle)
		}
		if err := source.Close(); err != nil {
			t.Fatalf("cycle %d close: %v", cycle, err)
		}
	}
}

func TestPubSubRunnerBuildCloseRebuild(t *testing.T) {
	server := pstest.NewServer()
	defer server.Close()
	t.Setenv("PUBSUB_EMULATOR_HOST", server.Addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admin, err := pubsub.NewClient(ctx, rebuildProject)
	if err != nil {
		t.Fatalf("create admin client: %v", err)
	}
	defer admin.Close()
	topicName := fmt.Sprintf("projects/%s/topics/rebuild-runner-topic", rebuildProject)
	if _, err := admin.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	cfg := &RunnerConfig{ProjectID: rebuildProject, Topic: "rebuild-runner-topic", PublishTimeout: 3 * time.Second}
	for cycle := 1; cycle <= 2; cycle++ {
		runner, err := NewRunner(&RunnerConfig{ProjectID: cfg.ProjectID, Topic: cfg.Topic, PublishTimeout: cfg.PublishTimeout})
		if err != nil {
			t.Fatalf("cycle %d construct runner: %v", cycle, err)
		}
		payload := fmt.Sprintf("runner-cycle-%d", cycle)
		if err := runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&pubsubRebuildSourceMsg{data: []byte(payload)}))); err != nil {
			t.Fatalf("cycle %d process: %v", cycle, err)
		}
		deadline := time.NewTimer(3 * time.Second)
		ticker := time.NewTicker(10 * time.Millisecond)
		found := false
		for !found {
			select {
			case <-deadline.C:
				t.Fatalf("cycle %d timed out waiting for published message", cycle)
			case <-ticker.C:
				messages := server.Messages()
				if len(messages) >= cycle && string(messages[cycle-1].Data) == payload {
					found = true
				}
			}
		}
		ticker.Stop()
		if !deadline.Stop() {
			<-deadline.C
		}
		if err := runner.Close(); err != nil {
			t.Fatalf("cycle %d close: %v", cycle, err)
		}
	}
}

type pubsubRebuildSourceMsg struct{ data []byte }

func (m *pubsubRebuildSourceMsg) GetID() []byte                           { return []byte("rebuild") }
func (m *pubsubRebuildSourceMsg) GetMetadata() (map[string]string, error) { return nil, nil }
func (m *pubsubRebuildSourceMsg) GetData() ([]byte, error)                { return m.data, nil }
func (m *pubsubRebuildSourceMsg) Ack(*message.Reply) error                { return nil }
func (m *pubsubRebuildSourceMsg) Nak() error                              { return nil }

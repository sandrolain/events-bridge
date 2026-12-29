package main

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

const (
	outageTopic        = "projects/outage-test-project/topics/outage-topic"
	outageSubscription = "projects/outage-test-project/subscriptions/outage-subscription"
)

// startOutageServer returns a server with a topic and a subscription, and a proxy that connectors use.
func startOutageServer(t *testing.T) (*pstest.Server, *testutil.Proxy) {
	t.Helper()
	server := pstest.NewServer()
	t.Cleanup(func() { _ = server.Close() })
	t.Setenv("PUBSUB_EMULATOR_HOST", server.Addr)
	admin, err := pubsub.NewClient(t.Context(), "outage-test-project")
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	_, err = admin.TopicAdminClient.CreateTopic(t.Context(), &pubsubpb.Topic{Name: outageTopic})
	require.NoError(t, err)
	_, err = admin.SubscriptionAdminClient.CreateSubscription(t.Context(), &pubsubpb.Subscription{Name: outageSubscription, Topic: outageTopic, AckDeadlineSeconds: 10})
	require.NoError(t, err)
	proxy := testutil.NewProxy(t, server.Addr)
	t.Setenv("PUBSUB_EMULATOR_HOST", proxy.Address)
	return server, proxy
}

func TestPubSubSourceReceivesAfterOutage(t *testing.T) {
	server, proxy := startOutageServer(t)
	testutil.ReceiveThroughOutage(t, func() testutil.OutageSource {
		source, err := NewSource(&SourceConfig{ProjectID: "outage-test-project", Subscription: "outage-subscription", MaxMessages: 10})
		require.NoError(t, err)
		return source.(*PubSubSource)
	}, func(payload string) error {
		server.Publish(outageTopic, []byte(payload), nil)
		return nil
	}, func() {
		proxy.Stop()
		time.Sleep(time.Second)
		proxy.Start(t)
	})
}

func TestPubSubRunnerLimitsFrozenServer(t *testing.T) {
	_, proxy := startOutageServer(t)
	runner, err := NewRunner(&RunnerConfig{ProjectID: "outage-test-project", Topic: "outage-topic", PublishTimeout: 500 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runner.Close()) })
	testutil.RequireLimitWhenFrozen(t, proxy, 5*time.Second, func() error {
		return runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte("event"), nil))))
	})
}

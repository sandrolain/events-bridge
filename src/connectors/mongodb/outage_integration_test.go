//go:build integration

package main

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// startMongoProxy returns a proxy to the test server and the URI to use it.
func startMongoProxy(t *testing.T) (*testutil.Proxy, string) {
	t.Helper()
	uri, err := url.Parse(mongoURI)
	require.NoError(t, err)
	proxy := testutil.NewProxy(t, uri.Host)
	uri.Host = proxy.Address
	return proxy, uri.String()
}

func TestMongoSourceReceivesAfterOutageIntegration(t *testing.T) {
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	collection := client.Database(testDatabase).Collection("outage_source")
	proxy, uri := startMongoProxy(t)
	testutil.ReceiveThroughOutage(t, func() testutil.OutageSource {
		source, err := NewSource(&SourceConfig{URI: uri, Database: testDatabase, Collection: "outage_source", FullDocument: "updateLookup", ConnectTimeout: 5 * time.Second})
		require.NoError(t, err)
		return source.(*MongoSource)
	}, func(payload string) error {
		_, err := collection.InsertOne(t.Context(), bson.M{"payload": payload})
		return err
	}, func() {
		proxy.Stop()
		time.Sleep(2 * time.Second)
		proxy.Start(t)
	})
}

func TestMongoRunnerLimitsFrozenServerIntegration(t *testing.T) {
	proxy, uri := startMongoProxy(t)
	runner, err := NewRunner(&RunnerConfig{URI: uri, Database: testDatabase, Collection: "frozen_runner", Operation: "insert", ConnectTimeout: 5 * time.Second, OperationTimeout: 500 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runner.Close()) })
	testutil.RequireLimitWhenFrozen(t, proxy, 5*time.Second, func() error {
		return runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"a":1}`), nil))))
	})
}

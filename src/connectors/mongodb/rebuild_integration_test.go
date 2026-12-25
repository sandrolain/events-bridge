//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoSourceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cfg := &SourceConfig{URI: mongoURI, Database: testDatabase, Collection: "rebuild_source", FullDocument: "updateLookup", ConnectTimeout: 10 * time.Second}
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(ctx)) }()
	collection := client.Database(cfg.Database).Collection(cfg.Collection)
	for i := 1; i <= 2; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		ch, err := source.Produce(ctx, 2)
		require.NoError(t, err)
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("timeout waiting for MongoDB change stream readiness")
		}
		name := fmt.Sprintf("cycle-%d", i)
		_, err = collection.InsertOne(ctx, bson.M{"name": name})
		require.NoError(t, err)
		select {
		case got := <-ch:
			data, err := got.GetSourceData()
			require.NoError(t, err)
			require.Contains(t, string(data), name)
			require.NoError(t, got.Ack(nil))
		case <-ctx.Done():
			t.Fatal("timeout waiting for MongoDB change event")
		}
		require.NoError(t, source.Close())
	}
}

func TestMongoRunnerBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := &RunnerConfig{URI: mongoURI, Database: testDatabase, Collection: "rebuild_runner", Operation: "insert", ConnectTimeout: 10 * time.Second, OperationTimeout: 5 * time.Second}
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(ctx)) }()
	collection := client.Database(cfg.Database).Collection(cfg.Collection)
	require.NoError(t, collection.Drop(ctx))
	for i := 1; i <= 2; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		name := fmt.Sprintf("cycle-%d", i)
		body := []byte(fmt.Sprintf(`{"name":%q}`, name))
		require.NoError(t, runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&TestMessage{id: []byte(name), data: body}))))
		var found bson.M
		require.NoError(t, collection.FindOne(ctx, bson.M{"name": name}).Decode(&found))
		require.Equal(t, name, found["name"])
		require.NoError(t, runner.Close())
	}
}

func TestMongoServiceBuildCloseRebuildIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := &ServiceConfig{URI: mongoURI, Database: testDatabase, ConnectTimeout: 10 * time.Second, Timeout: 5 * time.Second, MaxRows: 10, Queries: map[string]ServiceQueryConfig{
		"insert": {Kind: "write", Collection: "rebuild_service", Operation: "insertOne", Params: []string{"name"}, Document: map[string]any{"name": "${name}"}},
		"find":   {Kind: "read", Collection: "rebuild_service", Operation: "find", Params: []string{"name"}, Filter: map[string]any{"name": "${name}"}},
	}}
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(ctx)) }()
	require.NoError(t, client.Database(testDatabase).Collection("rebuild_service").Drop(ctx))
	for i := 1; i <= 2; i++ {
		service, err := NewService(cfg)
		require.NoError(t, err)
		name := fmt.Sprintf("cycle-%d", i)
		_, err = service.(interface {
			Exec(context.Context, string, map[string]any) (map[string]any, error)
		}).Exec(ctx, "insert", map[string]any{"name": name})
		require.NoError(t, err)
		rows, err := service.(interface {
			Query(context.Context, string, map[string]any) ([]map[string]any, error)
		}).Query(ctx, "find", map[string]any{"name": name})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, name, rows[0]["name"])
		require.NoError(t, service.Close())
	}
}

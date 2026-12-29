package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

func startJetStreamServer(t *testing.T, port int, storeDir string) *server.Server {
	t.Helper()
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: port, NoSystemAccount: true, JetStream: true, StoreDir: storeDir, NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(10*time.Second))
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	return srv
}

func newReconnectSource(t *testing.T, cfg *SourceConfig) (*NATSSource, <-chan error) {
	t.Helper()
	created, err := NewSource(cfg)
	require.NoError(t, err)
	source, ok := created.(*NATSSource)
	require.True(t, ok)
	faults := make(chan error, 4)
	source.SetFaultHandler(func(err error) { faults <- err })
	return source, faults
}

func receiveData(t *testing.T, events <-chan *message.RunnerMessage) string {
	t.Helper()
	select {
	case event := <-events:
		data, err := event.GetData()
		require.NoError(t, err)
		require.NoError(t, event.Ack(nil))
		return string(data)
	case <-time.After(15 * time.Second):
		t.Fatal("no event received")
		return ""
	}
}

func TestNATSJetStreamSourceResumesAfterServerRestart(t *testing.T) {
	storeDir := jetStreamDir(t)
	srv := startJetStreamServer(t, -1, storeDir)
	address, ok := srv.Addr().(*net.TCPAddr)
	require.True(t, ok)
	port := address.Port
	conn, err := nats.Connect(srv.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
	require.NoError(t, err)
	defer conn.Close()
	js, err := conn.JetStream()
	require.NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: "S", Subjects: []string{"s.a"}, Storage: nats.FileStorage})
	require.NoError(t, err)
	_, err = js.AddConsumer("S", &nats.ConsumerConfig{Durable: "C", AckPolicy: nats.AckExplicitPolicy})
	require.NoError(t, err)

	source, faults := newReconnectSource(t, &SourceConfig{Address: srv.ClientURL(), Subject: "s.a", Stream: "S", Consumer: "C", MaxReconnects: -1, ReconnectWait: 50 * time.Millisecond})
	events, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	_, err = js.Publish("s.a", []byte("before"))
	require.NoError(t, err)
	require.Equal(t, "before", receiveData(t, events))

	srv.Shutdown()
	srv.WaitForShutdown()
	startJetStreamServer(t, port, storeDir)
	require.Eventually(t, func() bool {
		_, err := js.Publish("s.a", []byte("after"))
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, "after", receiveData(t, events))
	require.Empty(t, faults)
	require.NoError(t, source.Close())
	require.Empty(t, faults)
}

func TestNATSJetStreamSourceReportsDeletedConsumer(t *testing.T) {
	srv := startJetStreamServer(t, -1, jetStreamDir(t))
	conn, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	defer conn.Close()
	js, err := conn.JetStream()
	require.NoError(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: "S", Subjects: []string{"s.a"}})
	require.NoError(t, err)
	_, err = js.AddConsumer("S", &nats.ConsumerConfig{Durable: "C", AckPolicy: nats.AckExplicitPolicy})
	require.NoError(t, err)
	source, faults := newReconnectSource(t, &SourceConfig{Address: srv.ClientURL(), Subject: "s.a", Stream: "S", Consumer: "C"})
	_, err = source.Produce(context.Background(), 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	time.Sleep(100 * time.Millisecond) // let the first fetch reach the server
	require.NoError(t, js.DeleteConsumer("S", "C"))
	select {
	case err := <-faults:
		require.ErrorContains(t, err, "JetStream consumer")
	case <-time.After(10 * time.Second):
		t.Fatal("the deleted consumer was not reported")
	}
}

func TestNATSSourceReportsClosedConnection(t *testing.T) {
	address, stop := startNATSServer(t)
	source, faults := newReconnectSource(t, &SourceConfig{Address: "nats://" + address, Subject: "s", MaxReconnects: 1, ReconnectWait: 10 * time.Millisecond})
	_, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	stop()
	select {
	case err := <-faults:
		require.ErrorContains(t, err, "NATS connection")
	case <-time.After(10 * time.Second):
		t.Fatal("the closed connection was not reported")
	}
	require.NoError(t, source.Close())
}

func TestNATSSourceCloseReportsNoFault(t *testing.T) {
	address, stop := startNATSServer(t)
	defer stop()
	source, faults := newReconnectSource(t, &SourceConfig{Address: "nats://" + address, Subject: "s"})
	_, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	require.NoError(t, source.Close())
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, faults)
}

func TestNATSKVWatchReceivesEveryKey(t *testing.T) {
	srv := startJetStreamServer(t, -1, jetStreamDir(t))
	conn, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	defer conn.Close()
	js, err := conn.JetStream()
	require.NoError(t, err)
	bucket, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "B"})
	require.NoError(t, err)
	source, _ := newReconnectSource(t, &SourceConfig{Address: srv.ClientURL(), Subject: "unused", Mode: "kv-watch", KVBucket: "B", KVKeys: []string{"one", "two"}})
	events, err := source.Produce(context.Background(), 4)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	for _, key := range []string{"one", "other", "two"} {
		_, err := bucket.PutString(key, "value-"+key)
		require.NoError(t, err)
	}
	var values []string
	for range 2 {
		select {
		case event := <-events:
			data, err := event.GetData()
			require.NoError(t, err)
			values = append(values, string(data))
		case <-time.After(5 * time.Second):
			t.Fatal("missing KV update")
		}
	}
	require.Equal(t, []string{"value-one", "value-two"}, values)
}

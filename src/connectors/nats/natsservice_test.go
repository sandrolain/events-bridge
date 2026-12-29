package main

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startNATSJetStreamServer(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for NATS server: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close temporary listener: %v", err)
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split NATS address: %v", err)
	}
	var portNumber int
	if _, err := fmt.Sscanf(port, "%d", &portNumber); err != nil {
		t.Fatalf("parse NATS port: %v", err)
	}
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: portNumber, JetStream: true, StoreDir: jetStreamDir(t), NoSystemAccount: true})
	if err != nil {
		t.Fatalf("create NATS server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(2 * time.Second) {
		t.Fatal("NATS server did not become ready")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return addr
}

func createServiceTestBucket(t *testing.T, address, bucket string) {
	t.Helper()
	conn, err := nats.Connect(address)
	if err != nil {
		t.Fatalf("connect to NATS server: %v", err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatalf("create JetStream client: %v", err)
	}
	if _, err := js.CreateKeyValue(context.Background(), jetstream.KeyValueConfig{Bucket: bucket, History: 3}); err != nil {
		t.Fatalf("create KV bucket: %v", err)
	}
}

func TestNATSServiceKeyValue(t *testing.T) {
	address := startNATSJetStreamServer(t)
	createServiceTestBucket(t, address, "service-test")
	service, err := NewService(&ServiceConfig{Address: address, Bucket: "service-test", Timeout: time.Second})
	if err != nil {
		t.Fatalf("create NATS service: %v", err)
	}
	defer service.Close()
	svc := service.(*NATSService)
	ctx := context.Background()

	if value, found, err := svc.Get(ctx, "missing"); err != nil || found || value != nil {
		t.Fatalf("Get(missing) = (%q, %t, %v), want (nil, false, nil)", value, found, err)
	}
	if err := svc.Set(ctx, "key", []byte("first"), 0); err != nil {
		t.Fatalf("Set first value: %v", err)
	}
	if value, found, err := svc.Get(ctx, "key"); err != nil || !found || string(value) != "first" {
		t.Fatalf("Get(key) = (%q, %t, %v), want (first, true, nil)", value, found, err)
	}
	if err := svc.Set(ctx, "key", []byte("second"), 0); err != nil {
		t.Fatalf("overwrite key: %v", err)
	}
	if value, found, err := svc.Get(ctx, "key"); err != nil || !found || string(value) != "second" {
		t.Fatalf("Get(overwritten key) = (%q, %t, %v), want (second, true, nil)", value, found, err)
	}
	if err := svc.Delete(ctx, "key"); err != nil {
		t.Fatalf("Delete(key): %v", err)
	}
	if _, found, err := svc.Get(ctx, "key"); err != nil || found {
		t.Fatalf("Get(deleted key) found=%t err=%v, want false, nil", found, err)
	}
	history, err := svc.kv.History(ctx, "key")
	if err != nil || len(history) != 3 || history[2].Operation() != jetstream.KeyValueDelete {
		t.Fatalf("History(deleted key) = %#v, %v; want two values and a retained delete marker", history, err)
	}
	if err := svc.Delete(ctx, "missing"); err != nil {
		t.Fatalf("Delete(missing): %v", err)
	}
	if err := svc.Set(ctx, "key", []byte("value"), time.Second); err == nil || !strings.Contains(err.Error(), "ttl is not supported by the NATS KV service") {
		t.Fatalf("Set with TTL error = %v, want unsupported TTL", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := svc.Get(cancelled, "key"); err == nil {
		t.Fatal("Get with cancelled context succeeded")
	}
}

func TestNATSServiceUnknownBucket(t *testing.T) {
	address := startNATSJetStreamServer(t)
	service, err := NewService(&ServiceConfig{Address: address, Bucket: "unknown", Timeout: time.Second})
	if err == nil {
		service.Close()
		t.Fatal("NewService with unknown bucket succeeded")
	}
	if !strings.Contains(err.Error(), "open NATS service KV bucket") {
		t.Fatalf("NewService error = %v, want wrapped bucket error", err)
	}
}

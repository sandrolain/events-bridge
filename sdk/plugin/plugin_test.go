package plugin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestServerSettlementCallbacks(t *testing.T) {
	ackReq, nakReq := &proto.AckReq{Uuid: []byte("ack")}, &proto.NakReq{Uuid: []byte("nak")}
	ackRes, nakRes := &proto.AckRes{}, &proto.NakRes{}
	s := &server{
		ack: func(_ context.Context, req *proto.AckReq) (*proto.AckRes, error) {
			if req != ackReq {
				t.Fatal("Ack request not forwarded")
			}
			return ackRes, nil
		},
		nak: func(_ context.Context, req *proto.NakReq) (*proto.NakRes, error) {
			if req != nakReq {
				t.Fatal("Nak request not forwarded")
			}
			return nakRes, nil
		},
	}
	if got, err := s.Ack(context.Background(), ackReq); got != ackRes || err != nil {
		t.Fatalf("Ack() = %p, %v", got, err)
	}
	if got, err := s.Nak(context.Background(), nakReq); got != nakRes || err != nil {
		t.Fatalf("Nak() = %p, %v", got, err)
	}
}

func TestServerCallbackErrorsAndUnimplemented(t *testing.T) {
	want := errors.New("failed")
	s := &server{ack: func(context.Context, *proto.AckReq) (*proto.AckRes, error) { return nil, want }, nak: func(context.Context, *proto.NakReq) (*proto.NakRes, error) { return nil, want }}
	if _, err := s.Ack(context.Background(), &proto.AckReq{}); !errors.Is(err, want) {
		t.Fatalf("Ack error = %v", err)
	}
	if _, err := s.Nak(context.Background(), &proto.NakReq{}); !errors.Is(err, want) {
		t.Fatalf("Nak error = %v", err)
	}
	s = &server{instance: &instance{status: proto.Status_STATUS_READY}}
	if _, err := s.Ack(context.Background(), &proto.AckReq{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Ack code = %s", status.Code(err))
	}
	if _, err := s.Nak(context.Background(), &proto.NakReq{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Nak code = %s", status.Code(err))
	}
	if _, err := s.Runner(context.Background(), &proto.PluginMessage{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Runner code = %s", status.Code(err))
	}
	if got := status.Code(s.Source(&proto.SourceReq{}, nil)); got != codes.Unimplemented {
		t.Fatalf("Source code = %s", got)
	}
}

func TestNewMessageAndGenerateID(t *testing.T) {
	id, err := GenerateID()
	if err != nil || len(id) != 16 {
		t.Fatalf("GenerateID() = %d bytes, %v", len(id), err)
	}
	metadata := map[string]string{"route": "west"}
	msg := NewMessage(id, metadata, []byte("payload"))
	if !bytes.Equal(msg.Uuid, id) || msg.Metadata["route"] != "west" || string(msg.Data) != "payload" {
		t.Fatalf("NewMessage() = %+v", msg)
	}
}

func TestStartConfigErrors(t *testing.T) {
	for _, tc := range []struct{ name, id, protocol, address, want string }{
		{"missing ID", "", "unix", "/tmp/x", "PLUGIN_ID"},
		{"missing protocol", "p", "", "/tmp/x", "PLUGIN_PROTOCOL"},
		{"invalid protocol", "p", "udp", "/tmp/x", "PLUGIN_PROTOCOL"},
		{"missing address", "p", "unix", "", "PLUGIN_ADDRESS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("PLUGIN_ID", tc.id)
			t.Setenv("PLUGIN_PROTOCOL", tc.protocol)
			t.Setenv("PLUGIN_ADDRESS", tc.address)
			if err := start(StartOptions{}, time.Second); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Start error = %v, want %s", err, tc.want)
			}
		})
	}
}

func setTestEnvironment(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "eb-plugin-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "p.sock")
	t.Setenv("PLUGIN_ID", "test")
	t.Setenv("PLUGIN_PROTOCOL", "unix")
	t.Setenv("PLUGIN_ADDRESS", socket)
	return socket
}

func connectPlugin(t *testing.T, socket string) proto.PluginServiceClient {
	t.Helper()
	// Dial only when the socket exists: a refused first attempt costs a one-second gRPC backoff.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("plugin socket was not created")
		}
		time.Sleep(time.Millisecond)
	}
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return proto.NewPluginServiceClient(conn)
}

func waitForStatus(t *testing.T, client proto.PluginServiceClient, want proto.Status) *proto.StatusRes {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		res, err := client.Status(ctx, &proto.StatusReq{}, grpc.WaitForReady(true))
		cancel()
		if err == nil && res.Status == want {
			return res
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("Status() did not reach %s before deadline", want)
	return nil
}

func shutdownPlugin(t *testing.T, client proto.PluginServiceClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := client.Shutdown(ctx, &proto.ShutdownReq{}, grpc.WaitForReady(true)); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
}

func TestStartSetupReadyAndGracefulShutdown(t *testing.T) {
	socket := setTestEnvironment(t)
	done := make(chan error, 1)
	go func() { done <- start(StartOptions{Setup: func(context.Context) error { return nil }}, time.Second) }()
	client := connectPlugin(t, socket)
	waitForStatus(t, client, proto.Status_STATUS_READY)
	shutdownPlugin(t, client)
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatalf("socket remains after shutdown: %v", err)
	}
}

func TestStartSetupErrorKeepsServing(t *testing.T) {
	socket := setTestEnvironment(t)
	setupEntered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Setup: func(context.Context) error { close(setupEntered); return errors.New("bad setup") }}, time.Second)
	}()
	<-setupEntered
	client := connectPlugin(t, socket)
	res := waitForStatus(t, client, proto.Status_STATUS_ERROR)
	if res.Error == nil || *res.Error != "setup failed: bad setup" {
		t.Fatalf("Status() = %+v, want setup failed error text", res)
	}
	shutdownPlugin(t, client)
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

func TestSetErrorBeforeSetupCompletesIsNotOverwritten(t *testing.T) {
	socket := setTestEnvironment(t)
	setupEntered, finishSetup := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Setup: func(context.Context) error { close(setupEntered); <-finishSetup; return nil }}, time.Second)
	}()
	<-setupEntered
	client := connectPlugin(t, socket)
	SetError(errors.New("runtime failure"))
	close(finishSetup)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	res, err := client.Status(ctx, &proto.StatusReq{}, grpc.WaitForReady(true))
	if err != nil || res.Status != proto.Status_STATUS_ERROR || res.Error == nil || *res.Error != "runtime failure" {
		t.Fatalf("Status() = %+v, %v", res, err)
	}
	shutdownPlugin(t, client)
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

func TestRepeatedShutdown(t *testing.T) {
	i := &instance{status: proto.Status_STATUS_READY, shutdown: make(chan struct{})}
	s := &server{instance: i}
	for range 2 {
		if _, err := s.Shutdown(context.Background(), &proto.ShutdownReq{}); err != nil {
			t.Fatalf("Shutdown() = %v", err)
		}
	}
	if i.status != proto.Status_STATUS_SHUTDOWN {
		t.Fatalf("status after repeated shutdown = %s", i.status)
	}
}

func TestInFlightRunnerCompletesDuringGracefulShutdown(t *testing.T) {
	socket := setTestEnvironment(t)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Runner: func(context.Context, *proto.PluginMessage) (*proto.PluginMessage, error) {
			close(entered)
			<-release
			return &proto.PluginMessage{Data: []byte("done")}, nil
		}}, time.Second)
	}()
	client := connectPlugin(t, socket)
	waitForStatus(t, client, proto.Status_STATUS_READY)
	callDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		res, err := client.Runner(ctx, &proto.PluginMessage{}, grpc.WaitForReady(true))
		if err == nil && string(res.Data) != "done" {
			err = fmt.Errorf("Runner response = %q", res.Data)
		}
		callDone <- err
	}()
	<-entered
	shutdownPlugin(t, client)
	close(release)
	if err := <-callDone; err != nil {
		t.Fatalf("in-flight Runner() = %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

func TestShutdownCancelsBlockedSourceAfterGrace(t *testing.T) {
	socket := setTestEnvironment(t)
	entered, canceled := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Source: func(_ *proto.SourceReq, stream proto.PluginService_SourceServer) error {
			close(entered)
			<-stream.Context().Done()
			close(canceled)
			return nil
		}}, 25*time.Millisecond)
	}()
	client := connectPlugin(t, socket)
	waitForStatus(t, client, proto.Status_STATUS_READY)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, err := client.Source(ctx, &proto.SourceReq{}, grpc.WaitForReady(true))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	<-entered
	shutdownPlugin(t, client)
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("blocked source was not cancelled")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

func TestShutdownDoesNotWaitForHandlerIgnoringCancellation(t *testing.T) {
	socket := setTestEnvironment(t)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Runner: func(context.Context, *proto.PluginMessage) (*proto.PluginMessage, error) {
			close(entered)
			<-release
			return &proto.PluginMessage{}, nil
		}}, 20*time.Millisecond)
	}()
	client := connectPlugin(t, socket)
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = client.Runner(ctx, &proto.PluginMessage{}, grpc.WaitForReady(true))
	}()
	<-entered
	shutdownPlugin(t, client)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start blocked on handler that ignores cancellation")
	}
	close(release)
	<-callDone
}

func TestStartWaitsForSetupToFinishAfterCancellation(t *testing.T) {
	socket := setTestEnvironment(t)
	setupCanceled, finishSetup := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Setup: func(ctx context.Context) error {
			<-ctx.Done()
			close(setupCanceled)
			<-finishSetup
			return ctx.Err()
		}}, 20*time.Millisecond)
	}()
	client := connectPlugin(t, socket)
	shutdownPlugin(t, client)
	select {
	case <-setupCanceled:
	case <-time.After(time.Second):
		t.Fatal("Setup did not observe cancellation")
	}
	select {
	case err := <-done:
		t.Fatalf("Start returned while Setup was running: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(finishSetup)
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

func TestStartReturnsWhenSetupNeverFinishes(t *testing.T) {
	socket := setTestEnvironment(t)
	release := make(chan struct{})
	defer close(release)
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Setup: func(context.Context) error { <-release; return nil }}, 20*time.Millisecond)
	}()
	shutdownPlugin(t, connectPlugin(t, socket))
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start blocked on Setup that ignores cancellation")
	}
}

func TestConcurrentStartRejected(t *testing.T) {
	socket := setTestEnvironment(t)
	setupEntered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- start(StartOptions{Setup: func(context.Context) error { close(setupEntered); <-release; return nil }}, time.Second)
	}()
	<-setupEntered
	if err := start(StartOptions{}, time.Second); err == nil || !strings.Contains(err.Error(), "already running") {
		t.Fatalf("concurrent Start() error = %v", err)
	}
	client := connectPlugin(t, socket)
	shutdownPlugin(t, client)
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

func ExampleNewMessage() {
	msg := NewMessage([]byte("id"), map[string]string{"kind": "example"}, []byte("data"))
	fmt.Println(string(msg.Uuid), msg.Metadata["kind"], string(msg.Data))
	// Output: id example data
}

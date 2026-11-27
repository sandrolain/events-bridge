//nolint:unused
package manager

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
	"github.com/sandrolain/events-bridge/src/message"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	gproto "google.golang.org/protobuf/proto"
)

type fakePluginClient struct {
	statusRes      *proto.StatusRes
	statusErr      error
	shutdownCalls  int
	shutdownErr    error
	sourceStream   grpc.ServerStreamingClient[proto.PluginMessage]
	sourceErr      error
	sourceCalls    int
	ackRequests    []*proto.AckReq
	ackErr         error
	ackDeadline    time.Time
	ackHasDeadline bool
	ackWaitForCtx  bool
	nakRequests    []*proto.NakReq
	nakErr         error
	nakDeadline    time.Time
	nakHasDeadline bool
	nakWaitForCtx  bool
	runnerResp     *proto.PluginMessage
	runnerErr      error
	runnerRequests []*proto.PluginMessage
	targetErr      error
	targetRequests []*proto.PluginMessage
}

func (f *fakePluginClient) Status(context.Context, *proto.StatusReq, ...grpc.CallOption) (*proto.StatusRes, error) {
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	if f.statusRes != nil {
		return f.statusRes, nil
	}
	return &proto.StatusRes{Status: proto.Status_STATUS_READY}, nil
}

func (f *fakePluginClient) Shutdown(context.Context, *proto.ShutdownReq, ...grpc.CallOption) (*proto.ShutdownRes, error) {
	f.shutdownCalls++
	if f.shutdownErr != nil {
		return nil, f.shutdownErr
	}
	return &proto.ShutdownRes{}, nil
}

func (f *fakePluginClient) Source(context.Context, *proto.SourceReq, ...grpc.CallOption) (grpc.ServerStreamingClient[proto.PluginMessage], error) {
	f.sourceCalls++
	if f.sourceErr != nil {
		return nil, f.sourceErr
	}
	return f.sourceStream, nil
}

func (f *fakePluginClient) Ack(ctx context.Context, req *proto.AckReq, _ ...grpc.CallOption) (*proto.AckRes, error) {
	f.ackRequests = append(f.ackRequests, req)
	f.ackDeadline, f.ackHasDeadline = ctx.Deadline()
	if f.ackWaitForCtx {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			return nil, errors.New("ACK context was not canceled")
		}
	}
	if f.ackErr != nil {
		return nil, f.ackErr
	}
	return &proto.AckRes{}, nil
}

func (f *fakePluginClient) Nak(ctx context.Context, req *proto.NakReq, _ ...grpc.CallOption) (*proto.NakRes, error) {
	f.nakRequests = append(f.nakRequests, req)
	f.nakDeadline, f.nakHasDeadline = ctx.Deadline()
	if f.nakWaitForCtx {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			return nil, errors.New("NAK context was not canceled")
		}
	}
	if f.nakErr != nil {
		return nil, f.nakErr
	}
	return &proto.NakRes{}, nil
}

func (f *fakePluginClient) Runner(_ context.Context, msg *proto.PluginMessage, _ ...grpc.CallOption) (*proto.PluginMessage, error) {
	f.runnerRequests = append(f.runnerRequests, clonePluginMessage(msg))
	if f.runnerErr != nil {
		return nil, f.runnerErr
	}
	if f.runnerResp != nil {
		return clonePluginMessage(f.runnerResp), nil
	}
	return &proto.PluginMessage{}, nil
}

func (f *fakePluginClient) Target(_ context.Context, msg *proto.PluginMessage, _ ...grpc.CallOption) (*proto.TargetRes, error) {
	f.targetRequests = append(f.targetRequests, clonePluginMessage(msg))
	if f.targetErr != nil {
		return nil, f.targetErr
	}
	return &proto.TargetRes{}, nil
}

func clonePluginMessage(msg *proto.PluginMessage) *proto.PluginMessage {
	if msg == nil {
		return nil
	}
	cloned := gproto.Clone(msg)
	result, ok := cloned.(*proto.PluginMessage)
	if !ok {
		return nil
	}
	return result
}

type fakeSourceStream struct {
	messages []*proto.PluginMessage
	errors   []error
	msgIdx   int
	errIdx   int
}

func (f *fakeSourceStream) Recv() (*proto.PluginMessage, error) {
	if f.msgIdx < len(f.messages) {
		msg := f.messages[f.msgIdx]
		f.msgIdx++
		return msg, nil
	}
	if f.errIdx < len(f.errors) {
		err := f.errors[f.errIdx]
		f.errIdx++
		return nil, err
	}
	return nil, io.EOF
}

func (f *fakeSourceStream) Header() (metadata.MD, error) {
	return nil, nil
}

func (f *fakeSourceStream) Trailer() metadata.MD {
	return nil
}

func (f *fakeSourceStream) CloseSend() error {
	return nil
}

func (f *fakeSourceStream) Context() context.Context {
	return context.Background()
}

func (f *fakeSourceStream) SendMsg(any) error {
	return nil
}

func (f *fakeSourceStream) RecvMsg(any) error {
	return nil
}

type runnerSourceStub struct {
	data        []byte
	dataErr     error
	metadata    map[string]string
	metadataErr error
}

func (s *runnerSourceStub) GetID() []byte { return nil }

func (s *runnerSourceStub) GetMetadata() (map[string]string, error) {
	if s.metadataErr != nil {
		return nil, s.metadataErr
	}
	return s.metadata, nil
}

func (s *runnerSourceStub) GetData() ([]byte, error) {
	if s.dataErr != nil {
		return nil, s.dataErr
	}
	return s.data, nil
}

func (s *runnerSourceStub) Ack() error { return nil }

func (s *runnerSourceStub) Nak() error { return nil }

func (s *runnerSourceStub) Reply(*message.ReplyData) error { return nil }

func newTestLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{AddSource: false}))
}

func TestPluginManagerCreateAndRetrieve(t *testing.T) {
	pm := &PluginManager{
		slog:    newTestLogger(io.Discard),
		plugins: make(map[string]*Plugin),
		server:  grpc.NewServer(),
	}
	t.Cleanup(pm.server.Stop)

	cfg := PluginConfig{Name: "demo", Exec: "noop", Protocol: "unix"}
	plugin, err := pm.CreatePlugin(cfg)
	if err != nil {
		t.Fatalf("CreatePlugin returned error: %v", err)
	}
	if plugin.Config.Name != cfg.Name {
		t.Fatalf("unexpected plugin name: %s", plugin.Config.Name)
	}
	if plugin.timeout != DefaultTimeout {
		t.Fatalf("expected default timeout, got %s", plugin.timeout)
	}

	if _, err := pm.CreatePlugin(cfg); err == nil {
		t.Fatalf("expected error creating plugin with duplicate name")
	}

	fetched, err := pm.GetPlugin(cfg.Name)
	if err != nil {
		t.Fatalf("GetPlugin error: %v", err)
	}
	if fetched != plugin {
		t.Fatalf("GetPlugin returned different instance")
	}

	if _, err := pm.GetPlugin("missing"); err == nil {
		t.Fatalf("expected error for missing plugin")
	}
}

func TestPluginManagerGetOrCreate(t *testing.T) {
	pm := &PluginManager{
		slog:    newTestLogger(io.Discard),
		plugins: make(map[string]*Plugin),
	}

	cfg := PluginConfig{Name: "sample", Exec: "noop", Protocol: "unix"}
	plugin, err := pm.GetOrCreatePlugin(cfg, false)
	if err != nil {
		t.Fatalf("GetOrCreatePlugin error: %v", err)
	}
	if plugin.Config.Name != cfg.Name {
		t.Fatalf("unexpected plugin name: %s", plugin.Config.Name)
	}

	again, err := pm.GetOrCreatePlugin(cfg, true)
	if err != nil {
		t.Fatalf("unexpected error retrieving existing plugin: %v", err)
	}
	if again != plugin {
		t.Fatalf("expected existing plugin instance to be reused")
	}
}

func TestGetPluginManagerSingleton(t *testing.T) {
	globManager = nil
	first, err := GetPluginManager()
	if err != nil {
		t.Fatalf("GetPluginManager error: %v", err)
	}
	second, err := GetPluginManager()
	if err != nil {
		t.Fatalf("GetPluginManager second call error: %v", err)
	}
	if first != second {
		t.Fatalf("expected same instance across calls")
	}
	globManager = nil
}

func TestPluginTargetSendsMessage(t *testing.T) {
	fakeClient := &fakePluginClient{}
	p := &Plugin{
		Config: PluginConfig{Name: "target"},
		client: fakeClient,
		slog:   newTestLogger(io.Discard),
	}

	metadata := map[string]string{"trace": "source", "foo": "bar"}
	data := []byte("payload")
	id := []byte("id-1")

	if err := p.Target(context.Background(), id, metadata, data); err != nil {
		t.Fatalf("Target returned error: %v", err)
	}
	if len(fakeClient.targetRequests) != 1 {
		t.Fatalf("expected one target request, got %d", len(fakeClient.targetRequests))
	}
	req := fakeClient.targetRequests[0]
	if string(req.Data) != "payload" {
		t.Fatalf("unexpected target data sent: %q", req.Data)
	}
	if req.Metadata["foo"] != "bar" {
		t.Fatalf("unexpected metadata sent: %#v", req.Metadata)
	}
}

// Metadata errors are now handled before calling Target; Target just forwards provided data.
// Keep a simple test to ensure Target handles empty metadata gracefully.
func TestPluginTargetHandlesEmptyMetadata(t *testing.T) {
	fakeClient := &fakePluginClient{}
	p := &Plugin{Config: PluginConfig{Name: "target"}, client: fakeClient, slog: newTestLogger(io.Discard)}
	if err := p.Target(context.Background(), []byte("id-2"), nil, []byte("data")); err != nil {
		t.Fatalf("Target returned error with empty metadata: %v", err)
	}
}

func TestPluginRunnerReturnsResponse(t *testing.T) {
	fakeClient := &fakePluginClient{
		runnerResp: &proto.PluginMessage{
			Uuid:     []byte("resp"),
			Data:     []byte("response"),
			Metadata: map[string]string{"status": "ok"},
		},
	}
	p := &Plugin{Config: PluginConfig{Name: "runner"}, client: fakeClient, slog: newTestLogger(io.Discard)}

	metadata := map[string]string{"foo": "bar"}
	data := []byte("payload")
	id := []byte("id-3")

	res, err := p.Runner(context.Background(), id, metadata, data)
	if err != nil {
		t.Fatalf("Runner returned error: %v", err)
	}
	if len(fakeClient.runnerRequests) != 1 {
		t.Fatalf("expected runner request to be sent")
	}
	respData, err := res.GetData()
	if err != nil {
		t.Fatalf("unexpected error getting response data: %v", err)
	}
	if string(respData) != "response" {
		t.Fatalf("unexpected response data: %q", respData)
	}
	respMeta, err := res.GetMetadata()
	if err != nil {
		t.Fatalf("unexpected error getting response metadata: %v", err)
	}
	if respMeta["status"] != "ok" {
		t.Fatalf("unexpected response metadata: %#v", respMeta)
	}
}

// Runner no longer extracts metadata from a message abstraction; provide simple call test.
func TestPluginRunnerHandlesEmptyMetadata(t *testing.T) {
	p := &Plugin{Config: PluginConfig{Name: "runner"}, client: &fakePluginClient{}, slog: newTestLogger(io.Discard)}
	if _, err := p.Runner(context.Background(), []byte("id-4"), nil, []byte("data")); err != nil {
		t.Fatalf("Runner returned error with empty metadata: %v", err)
	}
}

// Data errors are handled by callers before invoking Runner; ensure simple call works.
func TestPluginRunnerHandlesNilData(t *testing.T) {
	p := &Plugin{Config: PluginConfig{Name: "runner"}, client: &fakePluginClient{}, slog: newTestLogger(io.Discard)}
	if _, err := p.Runner(context.Background(), []byte("id-5"), map[string]string{"k": "v"}, nil); err != nil {
		t.Fatalf("Runner returned error with nil data: %v", err)
	}
}

func TestPluginSourceEmitsMessages(t *testing.T) {
	fakeStream := &fakeSourceStream{
		messages: []*proto.PluginMessage{
			{Uuid: []byte("1"), Data: []byte("a"), Metadata: map[string]string{"k": "v"}},
			{Uuid: []byte("2"), Data: []byte("b")},
		},
		errors: []error{io.EOF},
	}

	fakeClient := &fakePluginClient{sourceStream: fakeStream}
	p := &Plugin{Config: PluginConfig{Name: "source"}, client: fakeClient, slog: newTestLogger(io.Discard)}

	output, closeFn, err := p.Source(2, map[string]string{"foo": "bar"})
	if err != nil {
		t.Fatalf("Source returned error: %v", err)
	}

	for i := 0; i < 2; i++ {
		select {
		case msg := <-output:
			if msg == nil {
				t.Fatalf("received nil message")
			}
		case <-time.After(time.Second):
			t.Fatalf("timeout waiting for message %d", i)
		}
	}

	closeFn()

	select {
	case _, ok := <-output:
		if ok {
			t.Fatalf("expected channel to be closed")
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for channel close")
	}
}

func TestPluginSourceLogsErrors(t *testing.T) {
	buf := bytes.NewBuffer(nil)
	fakeStream := &fakeSourceStream{messages: nil, errors: []error{errors.New("boom"), io.EOF}}
	fakeClient := &fakePluginClient{sourceStream: fakeStream}
	p := &Plugin{Config: PluginConfig{Name: "source"}, client: fakeClient, slog: newTestLogger(buf)}

	output, closeFn, err := p.Source(1, nil)
	if err != nil {
		t.Fatalf("Source returned error: %v", err)
	}

	time.Sleep(150 * time.Millisecond)
	closeFn()

	select {
	case _, ok := <-output:
		if ok {
			t.Fatalf("expected channel without values")
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for channel close")
	}

	if !strings.Contains(buf.String(), "failed to receive input") {
		t.Fatalf("expected error log, got %q", buf.String())
	}
}

func TestPluginSourceReturnsErrorWhenClientFails(t *testing.T) {
	fakeClient := &fakePluginClient{sourceErr: errors.New("dial failed")}
	p := &Plugin{Config: PluginConfig{Name: "source"}, client: fakeClient, slog: newTestLogger(io.Discard)}
	if _, _, err := p.Source(1, nil); err == nil {
		t.Fatalf("expected error when source client fails")
	}
}

func TestPluginMessageAckAndNak(t *testing.T) {
	fakeClient := &fakePluginClient{}
	timeout := time.Second
	msg := &PluginMessage{
		res:     &proto.PluginMessage{Uuid: []byte("source-id")},
		client:  fakeClient,
		timeout: timeout,
	}

	reply := &message.ReplyData{
		Data:     []byte("processed"),
		Metadata: map[string]string{"stage": "done"},
	}
	if err := msg.Ack(reply); err != nil {
		t.Fatalf("Ack returned error: %v", err)
	}
	if len(fakeClient.ackRequests) != 1 {
		t.Fatalf("expected one ACK request, got %d", len(fakeClient.ackRequests))
	}
	ackReq := fakeClient.ackRequests[0]
	if string(ackReq.Uuid) != "source-id" {
		t.Fatalf("ACK UUID = %q, want source-id", ackReq.Uuid)
	}
	if ackReq.Reply == nil || string(ackReq.Reply.Data) != "processed" || ackReq.Reply.Metadata["stage"] != "done" {
		t.Fatalf("unexpected ACK reply payload: %#v", ackReq.Reply)
	}
	if remaining := time.Until(fakeClient.ackDeadline); !fakeClient.ackHasDeadline || remaining <= 0 || remaining > timeout {
		t.Fatalf("ACK deadline = %v, want within %s", fakeClient.ackDeadline, timeout)
	}

	if err := msg.Ack(nil); err != nil {
		t.Fatalf("Ack without reply returned error: %v", err)
	}
	if got := fakeClient.ackRequests[1].Reply; got != nil {
		t.Fatalf("ACK without reply data sent %#v, want nil", got)
	}

	if err := msg.Nak(); err != nil {
		t.Fatalf("Nak returned error: %v", err)
	}
	if len(fakeClient.nakRequests) != 1 || string(fakeClient.nakRequests[0].Uuid) != "source-id" {
		t.Fatalf("unexpected NAK request: %#v", fakeClient.nakRequests)
	}
	if remaining := time.Until(fakeClient.nakDeadline); !fakeClient.nakHasDeadline || remaining <= 0 || remaining > timeout {
		t.Fatalf("NAK deadline = %v, want within %s", fakeClient.nakDeadline, timeout)
	}
}

func TestPluginMessageSettlementReturnsRPCError(t *testing.T) {
	ackErr := errors.New("ack failed")
	nakErr := errors.New("nak failed")
	fakeClient := &fakePluginClient{ackErr: ackErr, nakErr: nakErr}
	msg := &PluginMessage{
		res:     &proto.PluginMessage{Uuid: []byte("source-id")},
		client:  fakeClient,
		timeout: time.Second,
	}

	if err := msg.Ack(nil); !errors.Is(err, ackErr) {
		t.Fatalf("Ack error = %v, want wrapped %v", err, ackErr)
	}
	if err := msg.Nak(); !errors.Is(err, nakErr) {
		t.Fatalf("Nak error = %v, want wrapped %v", err, nakErr)
	}
	if len(fakeClient.ackRequests) != 1 || len(fakeClient.nakRequests) != 1 {
		t.Fatalf("settlement calls = ACK %d, NAK %d; want one call each", len(fakeClient.ackRequests), len(fakeClient.nakRequests))
	}
}

func TestPluginMessageSettlementHonorsTimeoutWithoutRetry(t *testing.T) {
	fakeClient := &fakePluginClient{ackWaitForCtx: true, nakWaitForCtx: true}
	msg := &PluginMessage{
		res:     &proto.PluginMessage{Uuid: []byte("source-id")},
		client:  fakeClient,
		timeout: 20 * time.Millisecond,
	}

	if err := msg.Ack(nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ack error = %v, want context deadline exceeded", err)
	}
	if len(fakeClient.ackRequests) != 1 {
		t.Fatalf("ACK calls = %d, want one", len(fakeClient.ackRequests))
	}

	if err := msg.Nak(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Nak error = %v, want context deadline exceeded", err)
	}
	if len(fakeClient.nakRequests) != 1 {
		t.Fatalf("NAK calls = %d, want one", len(fakeClient.nakRequests))
	}
}

func TestPluginMessageSettlementWithoutClient(t *testing.T) {
	msg := &PluginMessage{res: &proto.PluginMessage{Uuid: []byte("source-id")}}

	if err := msg.Ack(nil); err == nil {
		t.Fatal("Ack without plugin client succeeded")
	}
	if err := msg.Nak(); err == nil {
		t.Fatal("Nak without plugin client succeeded")
	}
}

func TestPluginStopInvokesShutdownAndClose(t *testing.T) {
	listener := bufconn.Listen(1024)
	srv := grpc.NewServer()
	go func() {
		if err := srv.Serve(listener); err != nil {
			t.Logf("server error: %v", err)
		}
	}()
	t.Cleanup(func() {
		srv.Stop()
		listener.Close() //nolint:errcheck
	})

	conn, err := grpc.NewClient("bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to dial bufconn: %v", err)
	}

	fakeClient := &fakePluginClient{}
	p := &Plugin{
		Config: PluginConfig{Name: "stop"},
		client: fakeClient,
		conn:   conn,
		slog:   newTestLogger(io.Discard),
	}

	p.Stop()

	if fakeClient.shutdownCalls != 1 {
		t.Fatalf("expected shutdown to be invoked, got %d", fakeClient.shutdownCalls)
	}
}

func TestPluginManagerStop(t *testing.T) {
	fakeClient := &fakePluginClient{}
	pm := &PluginManager{
		slog: newTestLogger(io.Discard),
		plugins: map[string]*Plugin{
			"one": {Config: PluginConfig{Name: "one"}, client: fakeClient, slog: newTestLogger(io.Discard)},
		},
		server: grpc.NewServer(),
	}
	t.Cleanup(pm.server.Stop)

	if err := pm.Stop(); err != nil {
		t.Fatalf("unexpected error stopping plugin manager: %v", err)
	}

	if fakeClient.shutdownCalls != 1 {
		t.Fatalf("expected plugin shutdown to be called")
	}
}

func TestPluginStartUnsupportedProtocol(t *testing.T) {
	p := &Plugin{
		Config: PluginConfig{Name: "weird", Protocol: "invalid"},
		slog:   newTestLogger(io.Discard),
	}

	if err := p.Start(); err == nil || !strings.Contains(err.Error(), "unsupported protocol") {
		t.Fatalf("expected unsupported protocol error, got %v", err)
	}
}

func TestGetFreePort(t *testing.T) {
	port, err := GetFreePort()
	if err != nil {
		t.Fatalf("GetFreePort error: %v", err)
	}
	if port <= 0 {
		t.Fatalf("expected positive port, got %d", port)
	}
}

//nolint:unused
package manager

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	gproto "google.golang.org/protobuf/proto"
)

type fakePluginClient struct {
	statusHandler  func(context.Context) (*proto.StatusRes, error)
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
}

func TestPluginConfigRejectsLegacyEnvStringList(t *testing.T) {
	err := utils.ParseConfig(map[string]any{
		"name": "test", "exec": "test", "env": []string{"KEY=value"},
	}, new(PluginConfig))
	if err == nil || !strings.Contains(err.Error(), "env") {
		t.Fatalf("ParseConfig error = %v, want an error naming env", err)
	}
}

func TestPluginConfigWeaklyDecodesLegacyEnvLists(t *testing.T) {
	legacyValues := map[string]any{
		"empty list":   []string{},
		"list of maps": []map[string]string{{"KEY": "value"}},
	}
	for name, value := range legacyValues {
		t.Run(name, func(t *testing.T) {
			err := utils.ParseConfig(map[string]any{"name": "test", "exec": "test", "env": value}, new(PluginConfig))
			if err != nil {
				t.Fatalf("ParseConfig error = %v, WeaklyTypedInput was expected to accept this legacy list", err)
			}
		})
	}
}

func (f *fakePluginClient) Status(ctx context.Context, _ *proto.StatusReq, _ ...grpc.CallOption) (*proto.StatusRes, error) {
	if f.statusHandler != nil {
		return f.statusHandler(ctx)
	}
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

func (s *runnerSourceStub) Reply(*message.Reply) error { return nil }

func newTestLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{AddSource: false}))
}

type statusSequenceServer struct {
	proto.UnimplementedPluginServiceServer
	mu        sync.Mutex
	statuses  []proto.Status
	statusErr error
	calls     int
}

func (s *statusSequenceServer) Status(context.Context, *proto.StatusReq) (*proto.StatusRes, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.statusErr != nil {
		s.calls++
		return nil, s.statusErr
	}
	status := proto.Status_STATUS_READY
	if s.calls < len(s.statuses) {
		status = s.statuses[s.calls]
	}
	s.calls++
	return &proto.StatusRes{Status: status}, nil
}

func (s *statusSequenceServer) Shutdown(context.Context, *proto.ShutdownReq) (*proto.ShutdownRes, error) {
	return &proto.ShutdownRes{}, nil
}

func (s *statusSequenceServer) statusCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type shutdownExitServer struct {
	*statusSequenceServer
	server *grpc.Server
}

func (s *shutdownExitServer) Shutdown(context.Context, *proto.ShutdownReq) (*proto.ShutdownRes, error) {
	_, _ = os.Stdout.WriteString("final plugin line\n")
	time.AfterFunc(50*time.Millisecond, s.server.Stop)
	return &proto.ShutdownRes{}, nil
}

func TestPluginSubprocessHelper(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_PLUGIN_HELPER") != "1" {
		return
	}
	if value := os.Getenv("EVENTS_BRIDGE_PLUGIN_VALUE"); value != "left=right" {
		t.Fatalf("plugin environment value = %q, want %q", value, "left=right")
	}

	listener, err := net.Listen(os.Getenv("PLUGIN_PROTOCOL"), os.Getenv("PLUGIN_ADDRESS"))
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	baseServer := &statusSequenceServer{statuses: []proto.Status{
		proto.Status_STATUS_STARTUP,
		proto.Status_STATUS_READY,
	}}
	if os.Getenv("EVENTS_BRIDGE_PLUGIN_HELPER_MODE") == "shutdown-exit" {
		proto.RegisterPluginServiceServer(server, &shutdownExitServer{statusSequenceServer: baseServer, server: server})
	} else {
		proto.RegisterPluginServiceServer(server, baseServer)
	}
	if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		t.Fatalf("serve: %v", err)
	}
}

func TestPluginConnectRetriesUntilReady(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	statusServer := &statusSequenceServer{statuses: []proto.Status{
		proto.Status_STATUS_STARTUP,
		proto.Status_STATUS_READY,
	}}
	proto.RegisterPluginServiceServer(server, statusServer)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	plugin := &Plugin{
		Config:  PluginConfig{Name: "startup", Retry: 3, Delay: time.Millisecond},
		Address: listener.Addr().String(),
		timeout: time.Second,
		slog:    newTestLogger(io.Discard),
		ctx:     ctx,
		cancel:  cancel,
	}
	t.Cleanup(func() {
		cancel()
		if plugin.conn != nil {
			_ = plugin.conn.Close()
		}
	})

	if err := plugin.connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if got := statusServer.statusCallCount(); got != 2 {
		t.Fatalf("status calls = %d, want 2 before READY", got)
	}
}

func TestPluginConnectReturnsStatusRPCFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	statusServer := &statusSequenceServer{statusErr: errors.New("status unavailable")}
	proto.RegisterPluginServiceServer(server, statusServer)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	plugin := &Plugin{
		Config:  PluginConfig{Name: "startup-error", Retry: 1, Delay: time.Millisecond},
		Address: listener.Addr().String(),
		timeout: time.Second,
		slog:    newTestLogger(io.Discard),
		ctx:     ctx,
		cancel:  cancel,
	}
	t.Cleanup(func() {
		cancel()
		if plugin.conn != nil {
			_ = plugin.conn.Close()
		}
	})

	if err := plugin.connect(); err == nil || !strings.Contains(err.Error(), "failed to check status") {
		t.Fatalf("connect error = %v, want status RPC failure", err)
	}
	if got := statusServer.statusCallCount(); got != 2 {
		t.Fatalf("status calls = %d, want 2 including the configured retry", got)
	}
}

func TestPluginStartManagedProcess(t *testing.T) {
	manager := &PluginManager{
		slog:    newTestLogger(io.Discard),
		plugins: make(map[string]*Plugin),
	}

	cfg := PluginConfig{
		Name: "liveness-helper",
		Exec: os.Args[0],
		Args: []string{"-test.run=TestPluginSubprocessHelper"},
		Env: map[string]string{
			"EVENTS_BRIDGE_PLUGIN_HELPER": "1",
			"EVENTS_BRIDGE_PLUGIN_VALUE":  "left=right",
		},
		Protocol:       "tcp",
		Output:         true,
		Delay:          10 * time.Millisecond,
		Retry:          10,
		StatusInterval: 10 * time.Millisecond,
		Timeout:        300 * time.Millisecond,
	}
	plugin, err := manager.CreatePlugin(cfg)
	if err != nil {
		t.Fatalf("create plugin: %v", err)
	}
	if err := plugin.Start(); err != nil {
		t.Fatalf("start plugin: %v", err)
	}
	if helperIndex, valueIndex := envIndex(plugin.cmd.Env, "EVENTS_BRIDGE_PLUGIN_HELPER"), envIndex(plugin.cmd.Env, "EVENTS_BRIDGE_PLUGIN_VALUE"); helperIndex < 0 || valueIndex < 0 || helperIndex >= valueIndex {
		t.Fatalf("plugin environment keys are not in stable order: helper index %d, value index %d", helperIndex, valueIndex)
	}

	time.Sleep(3 * cfg.StatusInterval)
	plugin.Stop()
	plugin.Stop()
	if plugin.cmd.ProcessState == nil || plugin.cmd.ProcessState.Success() {
		t.Fatal("expected plugin process to be terminated during Stop")
	}
	if !plugin.stopped.Load() {
		t.Fatal("plugin was not marked stopped")
	}
}

func envIndex(env []string, key string) int {
	for index, value := range env {
		if strings.HasPrefix(value, key+"=") {
			return index
		}
	}
	return -1
}

func TestPluginCheckStatusUsesTimeoutAndParentContext(t *testing.T) {
	statusContexts := make(chan context.Context, 2)
	deadlineRemaining := make(chan time.Duration, 2)
	client := &fakePluginClient{
		statusHandler: func(ctx context.Context) (*proto.StatusRes, error) {
			statusContexts <- ctx
			deadline, ok := ctx.Deadline()
			if !ok {
				return nil, errors.New("status RPC context has no deadline")
			}
			deadlineRemaining <- time.Until(deadline)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	plugin := &Plugin{client: client, timeout: 25 * time.Millisecond}

	if _, err := plugin.checkStatus(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("checkStatus error = %v, want deadline exceeded", err)
	}
	<-statusContexts
	if remaining := <-deadlineRemaining; remaining <= 0 || remaining > plugin.timeout {
		t.Fatalf("status RPC deadline is outside configured timeout: %s", remaining)
	}

	parent, cancel := context.WithCancel(context.Background())
	plugin.timeout = time.Second
	result := make(chan error, 1)
	go func() {
		_, err := plugin.checkStatus(parent)
		result <- err
	}()
	statusCtx := <-statusContexts
	if remaining := <-deadlineRemaining; remaining <= 0 || remaining > plugin.timeout {
		t.Fatalf("status RPC parent context deadline is outside configured timeout: %s", remaining)
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("checkStatus error = %v, want parent cancellation", err)
	}
	if statusCtx.Err() != context.Canceled {
		t.Fatalf("status RPC context error = %v, want cancellation", statusCtx.Err())
	}
}

func TestPluginCheckStatusRejectsNilResponse(t *testing.T) {
	plugin := &Plugin{
		client:  &fakePluginClient{statusHandler: func(context.Context) (*proto.StatusRes, error) { return nil, nil }},
		timeout: time.Second,
	}

	if _, err := plugin.checkStatus(context.Background()); err == nil || !strings.Contains(err.Error(), "nil status response") {
		t.Fatalf("checkStatus error = %v, want nil status response error", err)
	}
}

func TestPluginStatusMonitorLogsAndContinues(t *testing.T) {
	var calls int
	callObserved := make(chan struct{}, 3)
	pluginError := "plugin unavailable"
	client := &fakePluginClient{
		statusHandler: func(context.Context) (*proto.StatusRes, error) {
			calls++
			callObserved <- struct{}{}
			switch calls {
			case 1:
				return &proto.StatusRes{Status: proto.Status_STATUS_ERROR, Error: &pluginError}, nil
			case 2:
				return nil, errors.New("temporary status failure")
			default:
				return &proto.StatusRes{Status: proto.Status_STATUS_READY}, nil
			}
		},
	}
	var logs bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	plugin := &Plugin{
		Config:  PluginConfig{Name: "monitor", StatusInterval: 20 * time.Millisecond},
		client:  client,
		timeout: time.Second,
		slog:    newTestLogger(&logs),
		ctx:     ctx,
	}
	done := make(chan struct{})
	go func() {
		plugin.startCheckStatus()
		close(done)
	}()

	for range 3 {
		select {
		case <-callObserved:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("timed out waiting for periodic status checks")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("status monitor did not stop after cancellation")
	}

	if plugin.stopped.Load() {
		t.Fatal("periodic status failures stopped the plugin")
	}
	if client.shutdownCalls != 0 {
		t.Fatalf("periodic status failures sent %d shutdown calls, want 0", client.shutdownCalls)
	}
	logOutput := logs.String()
	for _, expected := range []string{"Plugin is not ready", "status=STATUS_ERROR", "plugin unavailable", "Failed to check status", "temporary status failure"} {
		if !strings.Contains(logOutput, expected) {
			t.Errorf("status logs do not contain %q: %s", expected, logOutput)
		}
	}
}

func TestPluginStartRejectsNonPositiveStatusInterval(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second} {
		plugin := &Plugin{
			Config: PluginConfig{
				Name:           "invalid-interval",
				Exec:           os.Args[0],
				Protocol:       "unix",
				StatusInterval: interval,
			},
			slog: newTestLogger(io.Discard),
		}

		if err := plugin.Start(); err == nil || !strings.Contains(err.Error(), "status interval") {
			t.Errorf("Start with interval %s returned %v, want explicit status interval error", interval, err)
		}
		if plugin.cmd != nil {
			t.Errorf("Start with interval %s created a process command", interval)
		}
	}
}

func captureProcessOutput(t *testing.T, destination **os.File, run func()) string {
	t.Helper()

	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("create output pipe: %v", err)
	}
	original := *destination
	*destination = writer
	defer func() {
		*destination = original
		_ = writer.Close()
		_ = reader.Close()
	}()

	// Read while run writes: long output would otherwise fill the pipe and block it.
	var output []byte
	var readErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		output, readErr = io.ReadAll(reader)
	}()

	run()
	if err := writer.Close(); err != nil {
		t.Fatalf("close output pipe: %v", err)
	}
	*destination = original

	<-done
	if readErr != nil {
		t.Fatalf("read captured output: %v", readErr)
	}
	return string(output)
}

func TestPluginOutputPipeHandlers(t *testing.T) {
	plugin := &Plugin{
		Config: PluginConfig{Name: "pipe"},
		slog:   newTestLogger(io.Discard),
		ctx:    context.Background(),
	}

	stdout := captureProcessOutput(t, &os.Stdout, func() {
		plugin.handleStdoutPipe(io.NopCloser(strings.NewReader("stdout line\n")))
	})
	if stdout != "[PLUGIN: pipe] stdout line\n" {
		t.Fatalf("stdout output = %q", stdout)
	}

	stderr := captureProcessOutput(t, &os.Stderr, func() {
		plugin.handleStderrPipe(io.NopCloser(strings.NewReader("stderr line\n")))
	})
	if stderr != "[PLUGIN: pipe] stderr line\n" {
		t.Fatalf("stderr output = %q", stderr)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	plugin.ctx = ctx
	stdout = captureProcessOutput(t, &os.Stdout, func() {
		plugin.handleStdoutPipe(io.NopCloser(strings.NewReader("ignored\n")))
	})
	if stdout != "[PLUGIN: pipe] ignored\n" {
		t.Fatalf("stdout after cancellation = %q", stdout)
	}

	plugin.ctx = context.Background()
	plugin.stopped.Store(true)
	stderr = captureProcessOutput(t, &os.Stderr, func() {
		plugin.handleStderrPipe(io.NopCloser(strings.NewReader("ignored\n")))
	})
	if stderr != "[PLUGIN: pipe] ignored\n" {
		t.Fatalf("stderr after stop = %q", stderr)
	}
}

func TestPluginOutputForwardsLongLines(t *testing.T) {
	const prefix = "[PLUGIN: pipe] "
	fragment := strings.Repeat("x", outputLineLimit)
	tests := map[string]struct{ input, want string }{
		"at the limit":     {fragment + "\nnext\n", prefix + fragment + "\n" + prefix + "next\n"},
		"over the limit":   {fragment + fragment + "tail\nnext\n", prefix + fragment + "\n" + prefix + fragment + "\n" + prefix + "tail\n" + prefix + "next\n"},
		"empty line":       {"\nnext\n", prefix + "\n" + prefix + "next\n"},
		"unterminated end": {"first\nlast", prefix + "first\n" + prefix + "last\n"},
	}
	plugin := &Plugin{Config: PluginConfig{Name: "pipe"}, slog: newTestLogger(io.Discard)}
	handlers := map[string]struct {
		destination **os.File
		handle      func(io.ReadCloser)
	}{
		"stdout": {&os.Stdout, plugin.handleStdoutPipe},
		"stderr": {&os.Stderr, plugin.handleStderrPipe},
	}
	for name, test := range tests {
		for stream, handler := range handlers {
			t.Run(name+" "+stream, func(t *testing.T) {
				output := captureProcessOutput(t, handler.destination, func() {
					handler.handle(io.NopCloser(strings.NewReader(test.input)))
				})
				if output != test.want {
					t.Fatalf("forwarded %d bytes, want %d", len(output), len(test.want))
				}
			})
		}
	}
}

func TestPluginStopAllowsGracefulProcessExit(t *testing.T) {
	manager := &PluginManager{slog: newTestLogger(io.Discard), plugins: make(map[string]*Plugin)}
	plugin, err := manager.CreatePlugin(PluginConfig{
		Name: "graceful-helper", Exec: os.Args[0], Args: []string{"-test.run=TestPluginSubprocessHelper"},
		Env: map[string]string{
			"EVENTS_BRIDGE_PLUGIN_HELPER":      "1",
			"EVENTS_BRIDGE_PLUGIN_HELPER_MODE": "shutdown-exit",
			"EVENTS_BRIDGE_PLUGIN_VALUE":       "left=right",
		},
		Protocol: "tcp", Output: true, Delay: 10 * time.Millisecond, Retry: 10,
		StatusInterval: 10 * time.Millisecond, Timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("create plugin: %v", err)
	}
	if err := plugin.Start(); err != nil {
		t.Fatalf("start plugin: %v", err)
	}

	started := time.Now()
	output := captureProcessOutput(t, &os.Stdout, plugin.Stop)
	if elapsed := time.Since(started); elapsed >= plugin.timeout {
		t.Fatalf("Stop took %s, want less than timeout %s", elapsed, plugin.timeout)
	}
	if plugin.cmd.ProcessState == nil || !plugin.cmd.ProcessState.Success() {
		t.Fatalf("plugin process state = %v, want successful exit", plugin.cmd.ProcessState)
	}
	if !strings.Contains(output, "[PLUGIN: graceful-helper] final plugin line\n") {
		t.Fatalf("final plugin output was not forwarded: %q", output)
	}
}

func TestPluginStopReturnsQuicklyAfterProcessExit(t *testing.T) {
	manager := &PluginManager{slog: newTestLogger(io.Discard), plugins: make(map[string]*Plugin)}
	plugin, err := manager.CreatePlugin(PluginConfig{
		Name: "early-exit-helper", Exec: os.Args[0], Args: []string{"-test.run=TestPluginSubprocessHelper"},
		Env: map[string]string{
			"EVENTS_BRIDGE_PLUGIN_HELPER": "1",
			"EVENTS_BRIDGE_PLUGIN_VALUE":  "left=right",
		},
		Protocol: "tcp", Delay: 10 * time.Millisecond, Retry: 10,
		StatusInterval: 10 * time.Millisecond, Timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("create plugin: %v", err)
	}
	if err := plugin.Start(); err != nil {
		t.Fatalf("start plugin: %v", err)
	}
	started := time.Now()
	if err := plugin.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill helper: %v", err)
	}
	plugin.Stop()
	if elapsed := time.Since(started); elapsed >= plugin.timeout {
		t.Fatalf("Stop took %s after process exit, want less than timeout %s", elapsed, plugin.timeout)
	}
	if plugin.cmd.ProcessState == nil {
		t.Fatal("plugin process was not reaped")
	}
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

func TestPluginManagerScopedReferencesAndRebuild(t *testing.T) {
	pm := &PluginManager{slog: newTestLogger(io.Discard)}
	base := PluginConfig{
		Name: "scoped-plugin", Exec: os.Args[0],
		Args: []string{"-test.run=TestPluginSubprocessHelper"},
		Env:  map[string]string{"EVENTS_BRIDGE_PLUGIN_HELPER": "1", "EVENTS_BRIDGE_PLUGIN_HELPER_MODE": "shutdown-exit", "EVENTS_BRIDGE_PLUGIN_VALUE": "left=right"}, Protocol: "tcp",
		Delay: 10 * time.Millisecond, Retry: 10, StatusInterval: time.Hour,
	}
	firstCfg := base
	firstCfg.Scope = "bridge-one"
	first, err := pm.GetOrCreatePlugin(firstCfg, true)
	if err != nil {
		t.Fatalf("start first plugin: %v", err)
	}
	shared, err := pm.GetOrCreatePlugin(firstCfg, true)
	if err != nil {
		t.Fatalf("share first plugin: %v", err)
	}
	if first != shared {
		t.Fatal("same scope and name did not share the plugin")
	}
	secondCfg := base
	secondCfg.Scope = "bridge-two"
	second, err := pm.GetOrCreatePlugin(secondCfg, true)
	if err != nil {
		t.Fatalf("start second scoped plugin: %v", err)
	}
	if first == second || first.ID == second.ID {
		t.Fatal("different scopes reused one plugin process")
	}
	pm.ReleasePlugin(first)
	if first.cmd.ProcessState != nil {
		t.Fatal("plugin stopped while a shared reference remained")
	}
	pm.ReleasePlugin(shared)
	if first.cmd.ProcessState == nil {
		t.Fatal("plugin process was not reaped after final release")
	}
	pm.ReleasePlugin(first)
	pm.ReleasePlugin(second)

	rebuilt, err := pm.GetOrCreatePlugin(firstCfg, true)
	if err != nil {
		t.Fatalf("rebuild plugin after close: %v", err)
	}
	if rebuilt == first || rebuilt.ID == first.ID {
		t.Fatal("rebuild reused the stopped plugin")
	}
	pm.ReleasePlugin(rebuilt)
}

func TestPluginManagerStartFailureCanRetry(t *testing.T) {
	pm := &PluginManager{slog: newTestLogger(io.Discard)}
	cfg := PluginConfig{
		Name: "retry-plugin", Scope: "bridge", Exec: os.Args[0],
		Args: []string{"-test.run=TestPluginSubprocessHelper"}, Protocol: "tcp",
		Retry: 1, Delay: time.Millisecond, StatusInterval: time.Hour, Timeout: 100 * time.Millisecond,
	}
	if _, err := pm.GetOrCreatePlugin(cfg, true); err == nil {
		t.Fatal("expected first plugin start to fail")
	}
	if len(pm.plugins) != 0 {
		t.Fatal("failed plugin remained in the manager")
	}
	cfg.Env = map[string]string{"EVENTS_BRIDGE_PLUGIN_HELPER": "1", "EVENTS_BRIDGE_PLUGIN_VALUE": "left=right"}
	cfg.Delay = 10 * time.Millisecond
	cfg.Retry = 10
	cfg.StatusInterval = time.Hour
	plg, err := pm.GetOrCreatePlugin(cfg, true)
	if err != nil {
		t.Fatalf("retry plugin start: %v", err)
	}
	pm.ReleasePlugin(plg)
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

func TestPluginRunnerReturnsClientError(t *testing.T) {
	runnerErr := errors.New("runner unavailable")
	p := &Plugin{
		Config: PluginConfig{Name: "runner"},
		client: &fakePluginClient{runnerErr: runnerErr},
		slog:   newTestLogger(io.Discard),
	}

	if _, err := p.Runner(context.Background(), []byte("id"), nil, nil); !errors.Is(err, runnerErr) {
		t.Fatalf("Runner error = %v, want wrapped client error", err)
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

	output, closeFn, err := p.Source(2, map[string]string{"foo": "bar"}, func(err error) {
		t.Errorf("unexpected stream error: %v", err)
	})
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

func TestPluginSourceEndsOnStreamError(t *testing.T) {
	buf := bytes.NewBuffer(nil)
	streamErr := errors.New("boom")
	fakeStream := &fakeSourceStream{
		messages: []*proto.PluginMessage{{Uuid: []byte("1")}},
		errors:   []error{streamErr, errors.New("read after a terminal error")},
	}
	fakeClient := &fakePluginClient{sourceStream: fakeStream}
	p := &Plugin{Config: PluginConfig{Name: "source"}, client: fakeClient, slog: newTestLogger(buf)}

	var reported []error
	output, closeFn, err := p.Source(1, nil, func(err error) { reported = append(reported, err) })
	if err != nil {
		t.Fatalf("Source returned error: %v", err)
	}

	received := 0
	timeout := time.After(time.Second)
	for open := true; open; {
		select {
		case _, open = <-output:
			if open {
				received++
			}
		case <-timeout:
			t.Fatal("channel still open after the stream failed")
		}
	}
	closeFn() // closing after the failure must stay safe

	if received != 1 {
		t.Errorf("received %d messages before the error, want 1", received)
	}
	if len(reported) != 1 || !errors.Is(reported[0], streamErr) {
		t.Errorf("reported errors = %v, want only %v", reported, streamErr)
	}
	if fakeStream.errIdx != 1 {
		t.Errorf("stream returned %d errors, want no read after the first", fakeStream.errIdx)
	}
	if !strings.Contains(buf.String(), "failed to receive input") {
		t.Errorf("expected error log, got %q", buf.String())
	}
}

type blockedSourceStream struct {
	fakeSourceStream
	closed chan struct{}
}

func (s *blockedSourceStream) Recv() (*proto.PluginMessage, error) {
	<-s.closed
	return nil, context.Canceled
}

func TestPluginSourceCloseReportsNoError(t *testing.T) {
	stream := &blockedSourceStream{closed: make(chan struct{})}
	p := &Plugin{client: &fakePluginClient{sourceStream: stream}, slog: newTestLogger(io.Discard)}
	output, closeFn, err := p.Source(1, nil, func(err error) { t.Errorf("reported error after close: %v", err) })
	if err != nil {
		t.Fatalf("Source returned error: %v", err)
	}
	closeFn()
	close(stream.closed)
	select {
	case <-output:
	case <-time.After(time.Second):
		t.Fatal("channel still open after close")
	}
}

func TestPluginSourceReturnsErrorWhenClientFails(t *testing.T) {
	fakeClient := &fakePluginClient{sourceErr: errors.New("dial failed")}
	p := &Plugin{Config: PluginConfig{Name: "source"}, client: fakeClient, slog: newTestLogger(io.Discard)}
	if _, _, err := p.Source(1, nil, func(error) {}); err == nil {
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

	reply := &message.Reply{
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

func TestPluginMessageNilGetters(t *testing.T) {
	msg := &PluginMessage{}

	if id := msg.GetID(); id != nil {
		t.Fatalf("GetID = %q, want nil", id)
	}
	if _, err := msg.GetData(); err == nil {
		t.Fatal("GetData without a response succeeded")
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
		Config: PluginConfig{Name: "weird", Exec: os.Args[0], Protocol: "invalid"},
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

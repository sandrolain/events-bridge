// Package plugin is the public SDK for external gRPC plugins of Events Bridge.
//
// The bridge starts the plugin executable and passes the listening address in the environment.
// Start serves the calls of the bridge: the plugin is ready when Setup returns nil, and it stops
// when the bridge calls Shutdown. Calls in progress then have 3 seconds to finish before their
// contexts are cancelled. Start returns afterwards, so release resources after it and return from
// main. The bridge kills a process that does not exit within its configured timeout.
package plugin

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultShutdownGrace = 3 * time.Second
const cancelWait = 500 * time.Millisecond

// StartOptions holds the handlers of a plugin. A call without a handler returns Unimplemented.
// Handlers can run concurrently.
type StartOptions struct {
	// Source produces events. A plugin with Source must also set Ack and Nak.
	Source SourceFn
	// Ack settles an event whose pipeline succeeded.
	Ack AckFn
	// Nak settles an event whose pipeline failed.
	Nak NakFn
	// Runner transforms an event.
	Runner RunnerFn
	// Setup prepares the plugin. Without it the plugin is ready at once.
	Setup SetupFn
}

// SourceFn sends events to the stream until the stream context is cancelled. Every event needs a
// unique ID, reused when the same event is delivered again.
type SourceFn func(*proto.SourceReq, proto.PluginService_SourceServer) error

// AckFn acknowledges an event by ID, with optional reply data. Repeating a disposition must
// succeed; a conflicting one must return an error.
type AckFn func(context.Context, *proto.AckReq) (*proto.AckRes, error)

// NakFn rejects an event by ID, under the same rules as AckFn.
type NakFn func(context.Context, *proto.NakReq) (*proto.NakRes, error)

// RunnerFn returns the transformed event, or an error to fail it.
type RunnerFn func(context.Context, *proto.PluginMessage) (*proto.PluginMessage, error)

// SetupFn prepares a plugin. Its context is cancelled when shutdown begins. An error is reported to
// the bridge as the plugin status.
type SetupFn func(context.Context) error

type instance struct {
	mu            sync.Mutex
	status        proto.Status
	errMessage    string
	shutdown      chan struct{}
	shutdownOnce  sync.Once
	shutdownGrace time.Duration
}

var running struct {
	sync.Mutex
	instance *instance
}

// Start serves the plugin and blocks until the bridge shuts it down, then returns nil. It returns
// an error when the environment is invalid, the address cannot be used, serving fails, or another
// Start is running in this process.
//
// Start returns even if a handler or Setup ignores the cancellation of its context.
func Start(opts StartOptions) error {
	return start(opts, defaultShutdownGrace)
}

func start(opts StartOptions, grace time.Duration) error {
	running.Lock()
	if running.instance != nil {
		running.Unlock()
		return fmt.Errorf("plugin Start is already running")
	}
	i := &instance{status: proto.Status_STATUS_STARTUP, shutdown: make(chan struct{}), shutdownGrace: grace}
	running.instance = i
	running.Unlock()
	defer func() {
		running.Lock()
		if running.instance == i {
			running.instance = nil
		}
		running.Unlock()
	}()

	id, ok := os.LookupEnv("PLUGIN_ID")
	if !ok || id == "" {
		return fmt.Errorf("PLUGIN_ID is required")
	}
	protocol, ok := os.LookupEnv("PLUGIN_PROTOCOL")
	if !ok || protocol == "" {
		return fmt.Errorf("PLUGIN_PROTOCOL is required")
	}
	if protocol != "tcp" && protocol != "unix" {
		return fmt.Errorf("PLUGIN_PROTOCOL must be tcp or unix")
	}
	address, ok := os.LookupEnv("PLUGIN_ADDRESS")
	if !ok || address == "" {
		return fmt.Errorf("PLUGIN_ADDRESS is required")
	}

	lis, err := net.Listen(protocol, address)
	if err != nil {
		return fmt.Errorf("failed to listen on PLUGIN_ADDRESS: %w", err)
	}
	// The gRPC server owns the listener and closes it when it stops.

	setupCtx, cancelSetup := context.WithCancel(context.Background())
	defer cancelSetup()
	srv := &server{instance: i, source: opts.Source, ack: opts.Ack, nak: opts.Nak, runner: opts.Runner}
	grpcServer := grpc.NewServer()
	proto.RegisterPluginServiceServer(grpcServer, srv)
	serveErr := make(chan error, 1)
	go func() {
		slog.Info("serving plugin", "id", id, "protocol", protocol, "address", address)
		if err := grpcServer.Serve(lis); err != nil {
			serveErr <- fmt.Errorf("failed to serve plugin: %w", err)
		}
	}()

	setupDone := make(chan struct{})
	if opts.Setup == nil {
		i.setupSucceeded()
		close(setupDone)
	} else {
		go func() {
			defer close(setupDone)
			if err := opts.Setup(setupCtx); err != nil {
				i.setError(fmt.Errorf("setup failed: %w", err))
				return
			}
			i.setupSucceeded()
		}()
	}

	select {
	case <-i.shutdown:
		cancelSetup()
	case err := <-serveErr:
		cancelSetup()
		i.markShutdown()
		grpcServer.Stop()
		waitFor(setupDone, cancelWait)
		return err
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		<-setupDone
		close(stopped)
	}()
	if !waitFor(stopped, i.shutdownGrace) {
		grpcServer.Stop()
		waitFor(stopped, cancelWait)
	}
	return nil
}

// waitFor reports whether done is closed within the limit.
func waitFor(done <-chan struct{}, limit time.Duration) bool {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// SetError reports a fault to the bridge, which logs it at the next status check. The plugin keeps
// serving. It has no effect with a nil error, or when Start is not running or is shutting down.
func SetError(err error) {
	if err == nil {
		return
	}
	running.Lock()
	i := running.instance
	running.Unlock()
	if i != nil {
		i.setError(err)
	}
}

func (i *instance) setError(err error) {
	message := err.Error() // plugin code: call it without the lock
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.status != proto.Status_STATUS_SHUTDOWN {
		i.status = proto.Status_STATUS_ERROR
		i.errMessage = message
	}
}

func (i *instance) setupSucceeded() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.status == proto.Status_STATUS_STARTUP {
		i.status = proto.Status_STATUS_READY
	}
}

func (i *instance) markShutdown() {
	i.mu.Lock()
	i.status = proto.Status_STATUS_SHUTDOWN
	i.mu.Unlock()
	i.shutdownOnce.Do(func() { close(i.shutdown) })
}

func (i *instance) statusResponse() *proto.StatusRes {
	i.mu.Lock()
	defer i.mu.Unlock()
	res := &proto.StatusRes{Status: i.status}
	if i.errMessage != "" {
		message := i.errMessage
		res.Error = &message
	}
	return res
}

// GenerateID returns a cryptographically random 16-byte identifier.
func GenerateID() ([]byte, error) {
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	return id, nil
}

// NewMessage returns a message with the given event ID, metadata and data.
func NewMessage(id []byte, metadata map[string]string, data []byte) *proto.PluginMessage {
	return &proto.PluginMessage{Uuid: id, Metadata: metadata, Data: data}
}

type server struct {
	proto.UnimplementedPluginServiceServer
	instance *instance
	source   SourceFn
	ack      AckFn
	nak      NakFn
	runner   RunnerFn
}

func (s *server) Status(context.Context, *proto.StatusReq) (*proto.StatusRes, error) {
	return s.instance.statusResponse(), nil
}

func (s *server) Shutdown(context.Context, *proto.ShutdownReq) (*proto.ShutdownRes, error) {
	s.instance.markShutdown()
	return &proto.ShutdownRes{}, nil
}

func (s *server) Source(req *proto.SourceReq, stream proto.PluginService_SourceServer) error {
	if s.source != nil {
		return s.source(req, stream)
	}
	return status.Errorf(codes.Unimplemented, "method Source not implemented")
}

func (s *server) Ack(ctx context.Context, req *proto.AckReq) (*proto.AckRes, error) {
	if s.ack != nil {
		return s.ack(ctx, req)
	}
	return nil, status.Errorf(codes.Unimplemented, "method Ack not implemented")
}

func (s *server) Nak(ctx context.Context, req *proto.NakReq) (*proto.NakRes, error) {
	if s.nak != nil {
		return s.nak(ctx, req)
	}
	return nil, status.Errorf(codes.Unimplemented, "method Nak not implemented")
}

func (s *server) Runner(ctx context.Context, req *proto.PluginMessage) (*proto.PluginMessage, error) {
	if s.runner != nil {
		return s.runner(ctx, req)
	}
	return nil, status.Errorf(codes.Unimplemented, "method Runner not implemented")
}

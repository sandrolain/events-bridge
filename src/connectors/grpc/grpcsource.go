package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/grpc/proto"
	"github.com/sandrolain/events-bridge/src/message"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var _ connectors.Source = (*GRPCSource)(nil)

// SourceConfig defines the configuration for the gRPC source connector.
type SourceConfig struct {
	// Address is the TCP address to listen on. The default is loopback only; use a non-loopback
	// address together with TLS to accept connections from other hosts.
	Address string `mapstructure:"address" default:"127.0.0.1:50051" validate:"required"`

	// TLS configuration for secure connections
	TLS tlsconfig.Config `mapstructure:"tls"`

	// MaxConcurrentStreams limits the number of concurrent streams per connection
	MaxConcurrentStreams uint32 `mapstructure:"maxConcurrentStreams" default:"100"`

	// MaxReceiveMessageBytes limits the maximum message size in bytes (default: 4MB)
	MaxReceiveMessageBytes int `mapstructure:"maxReceiveMessageBytes" default:"4194304" validate:"gt=0"`
}

// NewSourceConfig creates a new SourceConfig instance.
// CheckHold refuses retry.maxElapsed because a caller waits for the result.
func (*SourceConfig) CheckHold() error { return connectors.ErrCallerWaiting }

func NewSourceConfig() any {
	return new(SourceConfig)
}

// NewSource creates a new gRPC source connector from the provided configuration.
func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	logger := slog.Default().With("context", "gRPC Source")

	return &GRPCSource{
		cfg:  cfg,
		slog: logger,
	}, nil
}

// GRPCSource implements the gRPC source connector.
type GRPCSource struct {
	connectors.FaultGuard
	proto.UnimplementedEventBridgeServiceServer
	cfg       *SourceConfig
	slog      *slog.Logger
	c         chan *message.RunnerMessage
	server    *grpc.Server
	serveDone chan struct{}
	closeOnce sync.Once
}

// Produce starts the gRPC server and returns a channel for incoming messages.
func (s *GRPCSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{Ack: true, Nak: true, Reply: true}
}

func (s *GRPCSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.slog = connectors.LoggerFromContext(ctx)
	s.c = make(chan *message.RunnerMessage, buffer)

	s.slog.Info("starting gRPC server", "address", s.cfg.Address, "tls", s.cfg.TLS.Enabled)
	if !s.cfg.TLS.Enabled && !isLoopbackAddress(s.cfg.Address) {
		s.slog.Warn("gRPC source listens on a non-loopback address without TLS; any host that can reach it can send messages", "address", s.cfg.Address)
	}

	// Create listener
	listener, err := net.Listen("tcp", s.cfg.Address)
	if err != nil {
		return nil, fmt.Errorf("failed to listen: %w", err)
	}

	// Configure gRPC server options
	var opts []grpc.ServerOption

	// Add TLS credentials if enabled
	if s.cfg.TLS.Enabled {
		tlsConfig, err := s.cfg.TLS.BuildServerConfig()
		if err != nil {
			if closeErr := listener.Close(); closeErr != nil {
				s.slog.Warn("failed to close gRPC listener", "error", closeErr)
			}
			return nil, fmt.Errorf("failed to build TLS config: %w", err)
		}
		creds := credentials.NewTLS(tlsConfig)
		opts = append(opts, grpc.Creds(creds))
	}

	// Add server configuration
	opts = append(opts,
		grpc.MaxConcurrentStreams(s.cfg.MaxConcurrentStreams),
		grpc.MaxRecvMsgSize(s.cfg.MaxReceiveMessageBytes),
		grpc.MaxSendMsgSize(s.cfg.MaxReceiveMessageBytes),
		grpc.WaitForHandlers(true),
	)

	// Create gRPC server
	s.server = grpc.NewServer(opts...)
	proto.RegisterEventBridgeServiceServer(s.server, s)

	// Start serving in a goroutine
	s.serveDone = make(chan struct{})
	go func() {
		defer s.Recover("gRPC server")
		defer close(s.serveDone)
		if err := s.server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			s.slog.Error("gRPC server error", "error", err)
			s.Fail("gRPC server", err)
		}
	}()

	return s.c, nil
}

// SendEvent handles a single event message.
func (s *GRPCSource) SendEvent(ctx context.Context, msg *proto.EventMessage) (response *proto.EventResponse, err error) {
	defer s.Recover("gRPC SendEvent", func() {
		response = &proto.EventResponse{Success: false, Error: strPtr("internal server error")}
		err = nil
	})
	s.slog.Debug("received single event", "uuid", msg.Uuid, "metadataEntries", len(msg.Metadata))

	grpcMsg := NewGRPCMessage(msg)
	runnerMsg := message.NewRunnerMessage(grpcMsg)

	// Send message to the channel
	select {
	case s.c <- runnerMsg:
	case <-ctx.Done():
		return &proto.EventResponse{
			Success: false,
			Error:   strPtr("context canceled"),
		}, nil
	}

	// Wait for acknowledgment
	select {
	case status := <-grpcMsg.done:
		if status == message.ResponseStatusAck {
			return &proto.EventResponse{Success: true}, nil
		}
		return &proto.EventResponse{
			Success: false,
			Error:   strPtr("message was not acknowledged"),
		}, nil
	case <-grpcMsg.reply:
		return &proto.EventResponse{Success: true}, nil
	case <-ctx.Done():
		return &proto.EventResponse{
			Success: false,
			Error:   strPtr("context canceled"),
		}, nil
	}
}

// StreamEvents handles multiple event messages via client streaming.
func (s *GRPCSource) StreamEvents(stream proto.EventBridgeService_StreamEventsServer) (err error) {
	defer s.Recover("gRPC StreamEvents", func() { err = fmt.Errorf("internal server error") })
	s.slog.Debug("received streaming events")

	messageCount := 0
	errorCount := 0

	for {
		msg, err := stream.Recv()
		if err != nil {
			// End of stream
			s.slog.Debug("stream ended", "messageCount", messageCount, "errorCount", errorCount)
			if errorCount > 0 {
				return stream.SendAndClose(&proto.EventResponse{
					Success: false,
					Error:   strPtr(fmt.Sprintf("processed %d messages with %d errors", messageCount, errorCount)),
				})
			}
			return stream.SendAndClose(&proto.EventResponse{Success: true})
		}

		messageCount++

		grpcMsg := NewGRPCMessage(msg)
		runnerMsg := message.NewRunnerMessage(grpcMsg)

		// Send message to the channel
		select {
		case s.c <- runnerMsg:
			// Wait for acknowledgment in a non-blocking way
			select {
			case status := <-grpcMsg.done:
				if status != message.ResponseStatusAck {
					errorCount++
					s.slog.Warn("message not acknowledged", "uuid", msg.Uuid)
				}
			case <-grpcMsg.reply:
				// Message acknowledged with reply
			case <-stream.Context().Done():
				return fmt.Errorf("stream context canceled")
			}
		case <-stream.Context().Done():
			return fmt.Errorf("stream context canceled")
		}
	}
}

// grpcStopTimeout bounds the graceful shutdown before pending calls are cancelled.
var grpcStopTimeout = 5 * time.Second

// stopServer lets pending calls finish, then cancels those still running after timeout.
func stopServer(server *grpc.Server, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.GracefulStop()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		server.Stop()
		<-done
	}
}

// Close stops the gRPC server and releases resources.
func (s *GRPCSource) Close() error {
	s.closeOnce.Do(func() {
		if s.server != nil {
			s.slog.Info("shutting down gRPC server")
			stopServer(s.server, grpcStopTimeout)
			// Serve closes the listener itself when the server stopped before it started.
			if s.serveDone != nil {
				<-s.serveDone
			}
		}
		if s.c != nil {
			close(s.c)
		}
	})
	return nil
}

// strPtr is a helper function to create a string pointer.
func strPtr(s string) *string {
	return &s
}

// isLoopbackAddress reports whether a host:port address is bound to a loopback interface only.
func isLoopbackAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// StableEventID marks GetID as usable for deduplication.
func (*GRPCSource) StableEventID() {}

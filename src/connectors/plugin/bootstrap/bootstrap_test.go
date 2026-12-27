package bootstrap

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestServerSettlementCallbacks(t *testing.T) {
	ackReq := &proto.AckReq{Uuid: []byte("ack-id")}
	nakReq := &proto.NakReq{Uuid: []byte("nak-id")}
	ackRes := &proto.AckRes{}
	nakRes := &proto.NakRes{}
	var gotAck *proto.AckReq
	var gotNak *proto.NakReq
	s := &server{
		ack: func(_ context.Context, req *proto.AckReq) (*proto.AckRes, error) {
			gotAck = req
			return ackRes, nil
		},
		nak: func(_ context.Context, req *proto.NakReq) (*proto.NakRes, error) {
			gotNak = req
			return nakRes, nil
		},
	}

	gotAckRes, err := s.Ack(context.Background(), ackReq)
	if err != nil {
		t.Fatalf("Ack returned error: %v", err)
	}
	if gotAck != ackReq || gotAckRes != ackRes {
		t.Fatalf("Ack callback got request/response %p/%p, want %p/%p", gotAck, gotAckRes, ackReq, ackRes)
	}

	gotNakRes, err := s.Nak(context.Background(), nakReq)
	if err != nil {
		t.Fatalf("Nak returned error: %v", err)
	}
	if gotNak != nakReq || gotNakRes != nakRes {
		t.Fatalf("Nak callback got request/response %p/%p, want %p/%p", gotNak, gotNakRes, nakReq, nakRes)
	}
}

func TestServerSettlementCallbackErrors(t *testing.T) {
	callbackErr := errors.New("settlement failed")
	s := &server{
		ack: func(context.Context, *proto.AckReq) (*proto.AckRes, error) {
			return nil, callbackErr
		},
		nak: func(context.Context, *proto.NakReq) (*proto.NakRes, error) {
			return nil, callbackErr
		},
	}

	if _, err := s.Ack(context.Background(), &proto.AckReq{}); !errors.Is(err, callbackErr) {
		t.Fatalf("Ack error = %v, want %v", err, callbackErr)
	}
	if _, err := s.Nak(context.Background(), &proto.NakReq{}); !errors.Is(err, callbackErr) {
		t.Fatalf("Nak error = %v, want %v", err, callbackErr)
	}
}

func TestServerSettlementCallbacksUnimplemented(t *testing.T) {
	s := &server{}

	if _, err := s.Ack(context.Background(), &proto.AckReq{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Ack without handler error code = %s, want %s", status.Code(err), codes.Unimplemented)
	}
	if _, err := s.Nak(context.Background(), &proto.NakReq{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Nak without handler error code = %s, want %s", status.Code(err), codes.Unimplemented)
	}
}

func TestServerCallbacksForwardRequestsAndResponses(t *testing.T) {
	ctx := context.Background()
	statusReq := &proto.StatusReq{}
	statusRes := &proto.StatusRes{Status: proto.Status_STATUS_READY}
	shutdownReq := &proto.ShutdownReq{Wait: strPointer("3s")}
	shutdownRes := &proto.ShutdownRes{}
	runnerReq := &proto.PluginMessage{Uuid: []byte("runner")}
	runnerRes := &proto.PluginMessage{Uuid: []byte("result")}
	targetRes := &proto.TargetRes{}
	var gotStatus *proto.StatusReq
	var gotShutdown *proto.ShutdownReq
	var gotRunner *proto.PluginMessage
	var gotTarget *proto.PluginMessage
	s := &server{
		status: func(_ context.Context, req *proto.StatusReq) (*proto.StatusRes, error) {
			gotStatus = req
			return statusRes, nil
		},
		shutdown: func(_ context.Context, req *proto.ShutdownReq) (*proto.ShutdownRes, error) {
			gotShutdown = req
			return shutdownRes, nil
		},
		runner: func(_ context.Context, req *proto.PluginMessage) (*proto.PluginMessage, error) {
			gotRunner = req
			return runnerRes, nil
		},
		target: func(_ context.Context, req *proto.PluginMessage) (*proto.TargetRes, error) {
			gotTarget = req
			return targetRes, nil
		},
	}
	if got, err := s.Status(ctx, statusReq); err != nil || got != statusRes || gotStatus != statusReq {
		t.Fatalf("Status() = %p, %v with request %p; want callback response/request %p/%p", got, err, gotStatus, statusRes, statusReq)
	}
	if got, err := s.Shutdown(ctx, shutdownReq); err != nil || got != shutdownRes || gotShutdown != shutdownReq {
		t.Fatalf("Shutdown() = %p, %v with request %p; want callback response/request %p/%p", got, err, gotShutdown, shutdownRes, shutdownReq)
	}
	if got, err := s.Runner(ctx, runnerReq); err != nil || got != runnerRes || gotRunner != runnerReq {
		t.Fatalf("Runner() = %p, %v with request %p; want callback response/request %p/%p", got, err, gotRunner, runnerRes, runnerReq)
	}
	if got, err := s.Target(ctx, runnerReq); err != nil || got != targetRes || gotTarget != runnerReq {
		t.Fatalf("Target() = %p, %v with request %p; want callback response/request %p/%p", got, err, gotTarget, targetRes, runnerReq)
	}
}

func TestPluginStatusAndResponseMessage(t *testing.T) {
	oldStatus, oldErr := pluginStatus, err
	pluginStatus, err = proto.Status_STATUS_STARTUP, nil
	t.Cleanup(func() { pluginStatus, err = oldStatus, oldErr })
	if !SetReady() || SetReady() || GetStatus() != proto.Status_STATUS_READY {
		t.Fatalf("SetReady/GetStatus state = %s; want one startup-to-ready transition", GetStatus())
	}
	SetError(errors.New("configuration rejected"))
	statusResponse := GetStatusResponse()
	if statusResponse.Status != proto.Status_STATUS_ERROR || statusResponse.Error == nil || *statusResponse.Error != "configuration rejected" {
		t.Fatalf("GetStatusResponse() = %+v; want error status and message", statusResponse)
	}
	id, err := GenerateId()
	if err != nil || len(id) != 16 {
		t.Fatalf("GenerateId() length/error = %d/%v; want 16/nil", len(id), err)
	}
	metadata := map[string]string{"route": "west"}
	response := ResponseMessage(id, metadata, []byte("data"))
	if !bytes.Equal(response.Uuid, id) || response.Metadata["route"] != "west" || string(response.Data) != "data" {
		t.Fatalf("ResponseMessage() = %+v; want copied fields", response)
	}
}

func TestServerDefaultsReportStatusAndUnimplementedMethods(t *testing.T) {
	oldStatus, oldErr := pluginStatus, err
	pluginStatus, err = proto.Status_STATUS_READY, nil
	t.Cleanup(func() { pluginStatus, err = oldStatus, oldErr })
	s := &server{}
	statusResponse, statusErr := s.Status(context.Background(), &proto.StatusReq{})
	if statusErr != nil || statusResponse.Status != proto.Status_STATUS_READY || statusResponse.Error != nil {
		t.Fatalf("default Status() = %+v, %v; want ready without error", statusResponse, statusErr)
	}
	if _, err := s.Runner(context.Background(), &proto.PluginMessage{}); status.Code(err) != codes.Unimplemented {
		got := status.Code(err)
		t.Fatalf("default Runner() error code = %s; want Unimplemented", got)
	}
	if _, err := s.Target(context.Background(), &proto.PluginMessage{}); status.Code(err) != codes.Unimplemented {
		got := status.Code(err)
		t.Fatalf("default Target() error code = %s; want Unimplemented", got)
	}
	if got := status.Code(s.Source(&proto.SourceReq{}, nil)); got != codes.Unimplemented {
		t.Fatalf("default Source() error code = %s; want Unimplemented", got)
	}
}

func TestRunStartRejectsMissingAndInvalidEnvironmentConfigBeforeListening(t *testing.T) {
	for _, test := range []struct {
		name     string
		protocol string
		want     string
	}{
		{name: "missing required values", want: "config validation failed"},
		{name: "unsupported protocol", protocol: "udp", want: "config validation failed"},
		{name: "malformed listen address", protocol: "tcp", want: "failed to listen"},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldConfig := cfg
			cfg = Config{}
			t.Cleanup(func() { cfg = oldConfig })
			t.Setenv("PLUGIN_ID", "test-plugin")
			t.Setenv("PLUGIN_PROTOCOL", test.protocol)
			address := "127.0.0.1:0"
			if test.name == "malformed listen address" {
				address = "not-a-host-port"
			}
			t.Setenv("PLUGIN_ADDRESS", address)
			if err := runStart(StartOptions{}); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("runStart() error = %v; want %q", err, test.want)
			}
		})
	}
}

func strPointer(value string) *string { return &value }

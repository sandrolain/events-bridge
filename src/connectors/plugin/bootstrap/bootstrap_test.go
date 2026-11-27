package bootstrap

import (
	"context"
	"errors"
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

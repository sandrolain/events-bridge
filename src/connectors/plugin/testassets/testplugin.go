package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/sandrolain/events-bridge/src/connectors/plugin/bootstrap"
	"github.com/sandrolain/events-bridge/src/connectors/plugin/proto"
)

// This test plugin is used only for unit tests of the plugin connector.
// It is built via task build-test-plugin-connector.
// Behaviour summary:
//  - Source: emits N (default 3) messages at 50ms interval then exits.
//  - Runner: wraps JSON data into CBOR with metadata passthrough.
//  - Target: records last received message timestamp (used only for success path) and returns empty response.
// Configuration is passed through environment variables or metadata not needed here; kept simple intentionally.

var totalMessages = 3
var interval = 50 * time.Millisecond
var settlementMu sync.Mutex
var settlements = make(map[string]bool)
var replyExpectedByID = make(map[string]bool)
var replyVerifiedByID = make(map[string]bool)

func main() {
	bootstrap.Start(bootstrap.StartOptions{
		Source: source,
		Ack:    ack,
		Nak:    nak,
		Runner: runner,
		Target: target,
		Setup: func() error {
			bootstrap.SetReady()
			return nil
		},
	})
}

func recordDisposition(id []byte, isAck bool) error {
	settlementMu.Lock()
	defer settlementMu.Unlock()

	key := string(id)
	if previous, ok := settlements[key]; ok {
		if previous != isAck {
			return fmt.Errorf("source message already settled with a conflicting disposition")
		}
		return nil
	}
	settlements[key] = isAck
	return nil
}

func verifyReply(req *proto.AckReq) error {
	settlementMu.Lock()
	defer settlementMu.Unlock()

	key := string(req.Uuid)
	expected, ok := replyExpectedByID[key]
	if !ok {
		return fmt.Errorf("source message ACK has unknown UUID")
	}
	if replyVerifiedByID[key] {
		return nil
	}
	if expected {
		if req.Reply == nil || string(req.Reply.Data) != "processed" || req.Reply.Metadata["processed"] != "true" {
			return fmt.Errorf("source message ACK has missing or invalid reply data")
		}
	} else if req.Reply != nil {
		return fmt.Errorf("source message ACK has unexpected reply data")
	}
	replyVerifiedByID[key] = true
	return nil
}

var ack bootstrap.AckFn = func(_ context.Context, req *proto.AckReq) (*proto.AckRes, error) {
	if err := verifyReply(req); err != nil {
		return nil, err
	}
	if err := recordDisposition(req.Uuid, true); err != nil {
		return nil, err
	}
	return &proto.AckRes{}, nil
}

var nak bootstrap.NakFn = func(_ context.Context, req *proto.NakReq) (*proto.NakRes, error) {
	if err := recordDisposition(req.Uuid, false); err != nil {
		return nil, err
	}
	return &proto.NakRes{}, nil
}

var source bootstrap.SourceFn = func(req *proto.SourceReq, stream proto.PluginService_SourceServer) error {
	for i := 0; i < totalMessages; i++ {
		id := make([]byte, 16)
		if _, err := rand.Read(id); err != nil {
			return fmt.Errorf("failed to generate random id: %w", err)
		}
		settlementMu.Lock()
		replyExpectedByID[string(id)] = i == 1
		settlementMu.Unlock()
		msgMap := map[string]any{"i": i, "ts": time.Now().UnixNano()}
		data, err := json.Marshal(msgMap)
		if err != nil {
			return fmt.Errorf("failed to marshal message: %w", err)
		}
		resp := bootstrap.ResponseMessage(id, map[string]string{"idx": fmt.Sprintf("%d", i)}, data)
		if err := stream.Send(resp); err != nil {
			return err
		}
		time.Sleep(interval)
	}
	return nil
}

var runner bootstrap.RunnerFn = func(ctx context.Context, req *proto.PluginMessage) (*proto.PluginMessage, error) {
	// Convert JSON data to CBOR - ignoring errors for test simplicity
	var tmp map[string]any
	if err := json.Unmarshal(req.GetData(), &tmp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal JSON: %w", err)
	}
	cborBytes, err := cbor.Marshal(tmp)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal CBOR: %w", err)
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, fmt.Errorf("failed to generate random id: %w", err)
	}
	return bootstrap.ResponseMessage(id, map[string]string{"processed": "true"}, cborBytes), nil
}

var target bootstrap.TargetFn = func(ctx context.Context, req *proto.PluginMessage) (*proto.TargetRes, error) {
	slog.Info("target received", "uuid", req.GetUuid())
	return &proto.TargetRes{}, nil
}

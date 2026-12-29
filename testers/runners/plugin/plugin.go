package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/sandrolain/events-bridge/sdk/plugin"
	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
)

func main() {
	if err := plugin.Start(plugin.StartOptions{
		Source: source,
		Ack:    ack,
		Nak:    nak,
		Runner: runner,
		Setup: func(context.Context) error {

			time.Sleep(2 * time.Second)

			return nil
		},
	}); err != nil {
		slog.Error("plugin failed", "error", err)
		os.Exit(1)
	}
}

var settlementMu sync.Mutex
var settlements = make(map[string]bool)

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

var ack plugin.AckFn = func(_ context.Context, req *proto.AckReq) (*proto.AckRes, error) {
	if err := recordDisposition(req.Uuid, true); err != nil {
		return nil, err
	}
	return &proto.AckRes{}, nil
}

var nak plugin.NakFn = func(_ context.Context, req *proto.NakReq) (*proto.NakRes, error) {
	if err := recordDisposition(req.Uuid, false); err != nil {
		return nil, err
	}
	return &proto.NakRes{}, nil
}

var source plugin.SourceFn = func(req *proto.SourceReq, stream proto.PluginService_SourceServer) error {
	timer := time.NewTicker(time.Second)
	var mem runtime.MemStats

	for {
		select {
		// Exit on stream context done
		case <-stream.Context().Done():
			return nil
		case <-timer.C:
			runtime.ReadMemStats(&mem)

			slog.Info("sending hardware stats")

			id, err := plugin.GenerateID()
			if err != nil {
				slog.Error("failed to generate ID", "error", err)
				continue
			}

			dataMap := map[string]interface{}{
				"cpu":  runtime.NumCPU(),
				"mem":  map[string]uint64{"Alloc": mem.Alloc, "TotalAlloc": mem.TotalAlloc, "Sys": mem.Sys, "NumGC": uint64(mem.NumGC)},
				"time": time.Now().String(),
			}

			data, err := json.Marshal(&dataMap)
			if err != nil {
				slog.Error("failed to marshal data", "error", err)
				continue
			}

			res := plugin.NewMessage(id, map[string]string{
				"time": time.Now().String(),
			}, data)

			// Send the Hardware stats on the stream
			err = stream.Send(res)
			if err != nil {
				slog.Error("failed to send hardware stats", "error", err)
			}
		}
	}
}

var runner plugin.RunnerFn = func(ctx context.Context, req *proto.PluginMessage) (*proto.PluginMessage, error) {
	data := req.GetData()

	oldId := req.GetUuid()
	oldIdHex := fmt.Sprintf("%x", oldId)

	id, err := plugin.GenerateID()
	if err != nil {
		return nil, fmt.Errorf("failed to generate ID: %w", err)
	}

	var jsonData map[string]interface{}
	err = json.Unmarshal(data, &jsonData)
	if err != nil {
		return nil, err
	}

	jsonBytes, err := cbor.Marshal(jsonData)
	if err != nil {
		return nil, err
	}

	return plugin.NewMessage(
		id,
		map[string]string{
			"content-type": "application/json",
			"uuid":         oldIdHex,
		},
		jsonBytes,
	), nil
}

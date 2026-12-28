package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/sdk/plugin"
	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
)

func source(req *proto.SourceReq, stream proto.PluginService_SourceServer) error {
	interval := time.Second
	for _, config := range req.GetConfigs() {
		if config.GetName() != "interval" {
			continue
		}
		parsed, err := time.ParseDuration(config.GetValue())
		if err != nil {
			return fmt.Errorf("parse interval: %w", err)
		}
		if parsed <= 0 {
			return fmt.Errorf("interval must be positive")
		}
		interval = parsed
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var sequence uint64
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-ticker.C:
			sequence++
			data, err := json.Marshal(map[string]uint64{"sequence": sequence})
			if err != nil {
				return fmt.Errorf("encode event: %w", err)
			}
			id, err := plugin.GenerateID()
			if err != nil {
				return fmt.Errorf("generate event ID: %w", err)
			}
			msg := plugin.NewMessage(id, map[string]string{"sequence": fmt.Sprint(sequence)}, data)
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

// ack and nak only log. A source that tracks its events must accept a repeated disposition for an ID
// and return an error for a conflicting one.
func ack(_ context.Context, req *proto.AckReq) (*proto.AckRes, error) {
	slog.Info("acknowledged event", "id", fmt.Sprintf("%x", req.GetUuid()))
	return &proto.AckRes{}, nil
}

func nak(_ context.Context, req *proto.NakReq) (*proto.NakRes, error) {
	slog.Info("negatively acknowledged event", "id", fmt.Sprintf("%x", req.GetUuid()))
	return &proto.NakRes{}, nil
}

func runner(_ context.Context, msg *proto.PluginMessage) (*proto.PluginMessage, error) {
	metadata := make(map[string]string, len(msg.GetMetadata())+1)
	for key, value := range msg.GetMetadata() {
		metadata[key] = value
	}
	metadata["processed-by"] = "external-plugin"
	return plugin.NewMessage(msg.GetUuid(), metadata, []byte(strings.ToUpper(string(msg.GetData())))), nil
}

func main() {
	if err := plugin.Start(plugin.StartOptions{Source: source, Ack: ack, Nak: nak, Runner: runner}); err != nil {
		slog.Error("plugin stopped with an error", "error", err)
		os.Exit(1)
	}
}

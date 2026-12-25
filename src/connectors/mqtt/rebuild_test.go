package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	mqttc "github.com/eclipse/paho.mqtt.golang"
	"github.com/sandrolain/events-bridge/src/message"
)

func TestMQTTSourceBuildCloseRebuild(t *testing.T) {
	addr, _, cleanup := startMochiBroker(t)
	defer cleanup()

	cfg := map[string]any{
		"address": addr, "topic": "rebuild/source", "clientId": "rebuild-source",
		"cleanSession": false, "qos": 1,
	}
	publisher := mqttc.NewClient(mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("rebuild-source-publisher"))
	if token := publisher.Connect(); !token.WaitTimeout(3*time.Second) || token.Error() != nil {
		t.Fatalf("publisher connect: %v", token.Error())
	}
	defer publisher.Disconnect(250)

	for cycle := 1; cycle <= 2; cycle++ {
		src := mustNewMQTTSource(t, cfg)
		ch, err := src.Produce(context.Background(), 1)
		if err != nil {
			t.Fatalf("cycle %d produce: %v", cycle, err)
		}

		payload := []byte(fmt.Sprintf("source-cycle-%d", cycle))
		token := publisher.Publish("rebuild/source", 1, false, payload)
		if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
			t.Fatalf("cycle %d publish: %v", cycle, token.Error())
		}
		select {
		case got := <-ch:
			data, err := got.GetData()
			if err != nil || string(data) != string(payload) {
				t.Fatalf("cycle %d received %q, want %q (err %v)", cycle, data, payload, err)
			}
			if err := got.Ack(nil); err != nil {
				t.Fatalf("cycle %d ack: %v", cycle, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("cycle %d timed out waiting for source message", cycle)
		}
		if err := src.Close(); err != nil {
			t.Fatalf("cycle %d close: %v", cycle, err)
		}
	}
}

func TestMQTTRunnerBuildCloseRebuild(t *testing.T) {
	addr, _, cleanup := startMochiBroker(t)
	defer cleanup()

	src := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "rebuild/runner", "clientId": "rebuild-runner-source", "qos": 1})
	ch, err := src.Produce(context.Background(), 2)
	if err != nil {
		t.Fatalf("source produce: %v", err)
	}
	defer src.Close() //nolint:errcheck

	cfg := map[string]any{"address": addr, "topic": "rebuild/runner", "clientId": "rebuild-runner", "qos": 1}
	for cycle := 1; cycle <= 2; cycle++ {
		runner := mustNewMQTTRunner(t, cfg)
		payload := fmt.Sprintf("runner-cycle-%d", cycle)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(&testSrcMsg{data: []byte(payload)})))
		cancel()
		if err != nil {
			t.Fatalf("cycle %d process: %v", cycle, err)
		}
		select {
		case got := <-ch:
			data, err := got.GetData()
			if err != nil || string(data) != payload {
				t.Fatalf("cycle %d received %q, want %q (err %v)", cycle, data, payload, err)
			}
			if err := got.Ack(nil); err != nil {
				t.Fatalf("cycle %d ack: %v", cycle, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("cycle %d timed out waiting for runner message", cycle)
		}
		if err := runner.Close(); err != nil {
			t.Fatalf("cycle %d close: %v", cycle, err)
		}
	}
}

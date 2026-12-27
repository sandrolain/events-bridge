package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	mqttc "github.com/eclipse/paho.mqtt.golang"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestSourceSettlementCapabilities(t *testing.T) {
	got := (&MQTTSource{}).SettlementCapabilities()
	if !got.Ack || !got.Nak || got.Reply {
		t.Fatalf("SettlementCapabilities() = %+v, want ACK and NAK support only", got)
	}
}

func TestMQTTSourceNewSourceValidation(t *testing.T) {
	// missing address
	if err := utils.ParseConfig(map[string]any{"address": "", "topic": "t", "clientId": "cid", "consumerGroup": "grp"}, new(SourceConfig)); err == nil {
		t.Fatal("expected error when address is empty")
	}
	// missing topic
	if err := utils.ParseConfig(map[string]any{"address": "localhost:1883", "topic": "", "clientId": "cid", "consumerGroup": "grp"}, new(SourceConfig)); err == nil {
		t.Fatal("expected error when topic is empty")
	}
}

func TestMQTTSourceCloseWithoutStart(t *testing.T) {
	src := mustNewMQTTSource(t, map[string]any{"address": "localhost:1883", "topic": "t", "clientId": "cid", "consumerGroup": "grp"})
	if err := src.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
}

func TestMQTTSourceHandlesAndSettlesMessageWithoutBroker(t *testing.T) {
	original := &mockMQTTMessage{id: 19, topic: "orders/created", payload: []byte("order")}
	source := &MQTTSource{
		cfg:  &SourceConfig{MessageTimeout: time.Second},
		slog: slog.New(slog.NewTextHandler(io.Discard, nil)),
		c:    make(chan *message.RunnerMessage, 1),
		stop: make(chan struct{}),
	}
	finished := make(chan struct{})
	go func() {
		source.handleMessage(context.Background(), original)
		close(finished)
	}()
	got := <-source.c
	data, err := got.GetData()
	if err != nil || string(data) != "order" {
		t.Fatalf("delivered payload = %q, %v; want order", data, err)
	}
	metadata, err := got.GetAllMetadata()
	if err != nil || metadata["topic"] != "orders/created" {
		t.Fatalf("delivered metadata = %#v, %v; want topic", metadata, err)
	}
	if err := got.Ack(nil); err != nil {
		t.Fatalf("settlement returned %v", err)
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("message handler did not finish after settlement")
	}
	if got := original.acks.Load(); got != 1 {
		t.Fatalf("broker ack calls = %d; want one", got)
	}
}

func TestMQTTSourceStopsBeforeQueueingMessage(t *testing.T) {
	source := &MQTTSource{cfg: &SourceConfig{}, c: make(chan *message.RunnerMessage), stop: make(chan struct{}), slog: slog.New(slog.NewTextHandler(io.Discard, nil))}
	close(source.stop)
	source.handleMessage(context.Background(), &mockMQTTMessage{topic: "orders/created"})
}

func TestMQTTSharedSubscriptionBasic(t *testing.T) {
	addr, cleanup := startMochi(t)
	defer cleanup()

	s1 := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "share/#", "clientId": "s1", "consumerGroup": "grp"})
	ch1, err := s1.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("s1 produce: %v", err)
	}
	defer s1.Close() //nolint:errcheck

	s2 := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "share/#", "clientId": "s2", "consumerGroup": "grp"})
	ch2, err := s2.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("s2 produce: %v", err)
	}
	defer s2.Close() //nolint:errcheck

	time.Sleep(500 * time.Millisecond)

	// publisher
	opts := mqttc.NewClientOptions().AddBroker("tcp://" + addr)
	opts.SetClientID(fmt.Sprintf("test-pub-shared-%d", time.Now().UnixNano()))
	pc := mqttc.NewClient(opts)
	ct := pc.Connect()
	if ok := ct.WaitTimeout(3 * time.Second); !ok || ct.Error() != nil {
		t.Fatalf("publisher connect: %v", ct.Error())
	}
	defer pc.Disconnect(250)

	// The broker picks a group member per message, not in turns: publish one
	// message at a time until both consumers have received at least one.
	got1, got2 := 0, 0
	for i := 0; i < 200 && (got1 == 0 || got2 == 0); i++ {
		payload := fmt.Sprintf("m%d", i)
		pt := pc.Publish("share/x", 0, false, []byte(payload))
		pt.Wait()
		if pt.Error() != nil {
			t.Fatalf("publish err: %v", pt.Error())
		}
		var m *message.RunnerMessage
		select {
		case m = <-ch1:
			got1++
		case m = <-ch2:
			got2++
		case <-time.After(5 * time.Second):
			t.Fatalf("timeout waiting shared message %s, got1=%d got2=%d", payload, got1, got2)
		}
		data, err := m.GetData()
		if err != nil || string(data) != payload {
			t.Fatalf("unexpected message %q, want %q (%v)", data, payload, err)
		}
		if err := m.Ack(nil); err != nil {
			t.Logf("failed to ack message: %v", err)
		}
	}
	if got1 == 0 || got2 == 0 {
		t.Fatalf("expected distribution across consumers, got1=%d got2=%d", got1, got2)
	}
	select {
	case <-ch1:
		t.Fatal("message delivered twice")
	case <-ch2:
		t.Fatal("message delivered twice")
	case <-time.After(200 * time.Millisecond):
	}
}

// A topic that already carries the $share prefix must not be handled twice.
func TestMQTTSharedTopicDeliversOnce(t *testing.T) {
	addr, cleanup := startMochi(t)
	defer cleanup()

	src := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "$share/grp/once/#", "clientId": "once"})
	ch, err := src.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("produce: %v", err)
	}
	defer src.Close() //nolint:errcheck

	pc := mqttc.NewClient(mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("once-pub"))
	if ct := pc.Connect(); !ct.WaitTimeout(3*time.Second) || ct.Error() != nil {
		t.Fatalf("publisher connect: %v", ct.Error())
	}
	defer pc.Disconnect(250)
	if pt := pc.Publish("once/x", 0, false, []byte("m")); pt.Wait() && pt.Error() != nil {
		t.Fatalf("publish: %v", pt.Error())
	}

	select {
	case m := <-ch:
		if err := m.Ack(nil); err != nil {
			t.Fatalf("ack: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
	}
	select {
	case <-ch:
		t.Fatal("message delivered twice")
	case <-time.After(200 * time.Millisecond):
	}
}

func mustNewMQTTSource(t *testing.T, opts map[string]any) *MQTTSource {
	t.Helper()
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(opts, cfg); err != nil {
		t.Fatalf("failed to parse source config: %v", err)
	}
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	mqttSrc, ok := src.(*MQTTSource)
	if !ok {
		t.Fatalf("expected *MQTTSource, got %T", src)
	}
	return mqttSrc
}

func TestMQTTPersistentSessionSettlement(t *testing.T) {
	for _, tc := range []struct {
		name           string
		qos            byte
		ack, redeliver bool
		group          string
	}{
		{"nak", 1, false, true, ""}, {"ack", 1, true, false, ""}, {"qos0", 0, false, false, ""}, {"qos2", 2, false, true, ""}, {"shared-nak", 1, false, true, "group"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, broker, cleanup := startMochiBroker(t)
			defer cleanup()
			cfg := map[string]any{"address": addr, "topic": "settlement/test", "clientId": "persistent-test", "cleanSession": false, "qos": tc.qos, "messageTimeout": "100ms"}
			cfg["consumerGroup"] = tc.group
			src := mustNewMQTTSource(t, cfg)
			ch, err := src.Produce(context.Background(), 1)
			if err != nil {
				t.Fatal(err)
			}
			reserveMochiPacketID(t, broker, "persistent-test")
			opts := mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("publisher")
			publisher := mqttc.NewClient(opts)
			token := publisher.Connect()
			if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
				t.Fatalf("connect: %v", token.Error())
			}
			defer publisher.Disconnect(250)
			token = publisher.Publish("settlement/test", tc.qos, false, "event")
			if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
				t.Fatalf("publish: %v", token.Error())
			}
			var m interface {
				Ack(*message.Reply) error
				Nak() error
			}
			select {
			case m = <-ch:
			case <-time.After(3 * time.Second):
				t.Fatal("delivery timed out")
			}
			if tc.ack {
				err = m.Ack(nil)
			} else {
				err = m.Nak()
			}
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(150 * time.Millisecond)
			if err := src.Close(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(300 * time.Millisecond)
			src = mustNewMQTTSource(t, cfg)
			ch, err = src.Produce(context.Background(), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close() //nolint:errcheck
			select {
			case m := <-ch:
				if !tc.redeliver {
					t.Fatal("unexpected redelivery")
				}
				if err := m.Ack(nil); err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				if tc.redeliver {
					t.Fatal("expected redelivery")
				}
			}
		})
	}
}

func TestMQTTPersistentSessionQueuedMessages(t *testing.T) {
	addr, broker, cleanup := startMochiBroker(t)
	defer cleanup()
	cfg := map[string]any{"address": addr, "topic": "queued/test", "clientId": "queued-client", "cleanSession": false, "qos": 1, "messageTimeout": "30s"}
	src := mustNewMQTTSource(t, cfg)
	if _, err := src.Produce(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	reserveMochiPacketID(t, broker, "queued-client")
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	pub := mqttc.NewClient(mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("queued-publisher"))
	token := pub.Connect()
	if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
		t.Fatalf("connect: %v", token.Error())
	}
	defer pub.Disconnect(250)
	for i := 0; i < 4; i++ {
		token = pub.Publish("queued/test", 1, false, fmt.Sprintf("%d", i))
		if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
			t.Fatalf("publish: %v", token.Error())
		}
	}
	src = mustNewMQTTSource(t, cfg)
	type result struct {
		ch  <-chan *message.RunnerMessage
		err error
	}
	results := make(chan result, 1)
	go func() { ch, err := src.Produce(context.Background(), 1); results <- result{ch, err} }()
	var ch <-chan *message.RunnerMessage
	select {
	case r := <-results:
		if r.err != nil {
			t.Fatal(r.err)
		}
		ch = r.ch
	case <-time.After(5 * time.Second):
		t.Fatal("Produce blocked on queued messages")
	}
	defer src.Close() //nolint:errcheck
	seen := make(map[string]bool)
	for i := 0; i < 4; i++ {
		select {
		case m := <-ch:
			data, err := m.GetData()
			if err != nil || seen[string(data)] {
				t.Fatalf("message %d: %q, %v", i, data, err)
			}
			seen[string(data)] = true
			if err := m.Ack(nil); err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d timed out", i)
		}
	}
	for i := 0; i < 4; i++ {
		if !seen[fmt.Sprintf("%d", i)] {
			t.Fatalf("missing message %d", i)
		}
	}
}

func TestMQTTResumedSessionIgnoresOldSubscription(t *testing.T) {
	addr, broker, cleanup := startMochiBroker(t)
	defer cleanup()
	old := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "old/topic", "clientId": "old-session", "cleanSession": false, "qos": 1})
	if _, err := old.Produce(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	reserveMochiPacketID(t, broker, "old-session")
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	pub := mqttc.NewClient(mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("old-publisher"))
	token := pub.Connect()
	if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
		t.Fatalf("connect: %v", token.Error())
	}
	defer pub.Disconnect(250)
	for _, topic := range []string{"old/topic", "new/topic"} {
		token = pub.Publish(topic, 1, false, topic)
		if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
			t.Fatalf("publish: %v", token.Error())
		}
	}
	waitForMochiInflight(t, broker, "old-session", 1)
	src := mustNewMQTTSource(t, map[string]any{"address": addr, "topic": "new/topic", "clientId": "old-session", "cleanSession": false, "qos": 1})
	ch, err := src.Produce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close() //nolint:errcheck
	token = pub.Publish("new/topic", 1, false, "expected")
	if !token.WaitTimeout(3*time.Second) || token.Error() != nil {
		t.Fatalf("publish: %v", token.Error())
	}
	select {
	case m := <-ch:
		data, err := m.GetData()
		if err != nil || string(data) != "expected" {
			t.Fatalf("unexpected message %q: %v", data, err)
		}
		if err := m.Ack(nil); err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("matching message timed out")
	}
	select {
	case m := <-ch:
		data, _ := m.GetData()
		t.Fatalf("unexpected message %q", data)
	case <-time.After(300 * time.Millisecond):
	}
	waitForMochiInflight(t, broker, "old-session", 0)
}

func TestMQTTSourceSettlementCapabilityModes(t *testing.T) {
	// The consumer group only changes the shared-subscription topic; settlement is manual in both modes.
	for _, group := range []string{"", "workers"} {
		source := &MQTTSource{cfg: &SourceConfig{ConsumerGroup: group}}
		if got := source.SettlementCapabilities(); got != (connectors.SettlementCapabilities{Ack: true, Nak: true}) {
			t.Fatalf("consumerGroup %q: SettlementCapabilities() = %+v, want ACK and NAK", group, got)
		}
	}
}

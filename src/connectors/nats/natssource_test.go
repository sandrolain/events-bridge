package main

import (
	"context"
	"testing"
	"time"

	natsc "github.com/nats-io/nats.go"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

const errUnexpected = "unexpected error: %v"

func TestNATSSourceNewSourceValidation(t *testing.T) {
	if err := utils.ParseConfig(map[string]any{"address": "", "subject": "s", "queueGroup": "g"}, new(SourceConfig)); err == nil {
		t.Fatal("expected error when address is empty")
	}
	if err := utils.ParseConfig(map[string]any{"address": "nats://127.0.0.1:4222", "subject": "", "queueGroup": "g"}, new(SourceConfig)); err == nil {
		t.Fatal("expected error when subject is empty")
	}
}

func TestNATSSourceCloseWithoutStart(t *testing.T) {
	src := mustNewNATSSource(t, map[string]any{"address": "nats://127.0.0.1:4222", "subject": "s", "queueGroup": "g"})
	if err := src.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
}

func TestNATSQueueGroupBasic(t *testing.T) {
	addr, cleanup := startNATSServer(t)
	defer cleanup()

	s1 := mustNewNATSSource(t, map[string]any{"address": addr, "subject": "share.*", "queueGroup": "grp"})
	ch1, err := s1.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("s1 produce: %v", err)
	}
	defer s1.Close() //nolint:errcheck

	s2 := mustNewNATSSource(t, map[string]any{"address": addr, "subject": "share.*", "queueGroup": "grp"})
	ch2, err := s2.Produce(context.Background(), 10)
	if err != nil {
		t.Fatalf("s2 produce: %v", err)
	}
	defer s2.Close() //nolint:errcheck

	time.Sleep(200 * time.Millisecond)

	// publisher
	nc, err := natsc.Connect(addr)
	if err != nil {
		t.Fatalf("publisher connect: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := nc.Publish("share.x", []byte("m")); err != nil {
			t.Fatalf("publish err: %v", err)
		}
	}
	nc.Flush() //nolint:errcheck
	nc.Close()

	got1, got2 := 0, 0
	timeout := time.After(5 * time.Second)
	for got1+got2 < 10 {
		select {
		case m := <-ch1:
			if err := m.Ack(nil); err != nil {
				t.Logf("failed to ack message: %v", err)
			}
			got1++
		case m := <-ch2:
			if err := m.Ack(nil); err != nil {
				t.Logf("failed to ack message: %v", err)
			}
			got2++
		case <-timeout:
			t.Fatalf("timeout waiting queue messages, got1=%d got2=%d", got1, got2)
		}
	}
	if got1 == 0 || got2 == 0 {
		t.Fatalf("expected distribution across consumers, got1=%d got2=%d", got1, got2)
	}
}

func TestNATSRequestModeRepliesToOriginalRequester(t *testing.T) {
	messages, client := startNATSRequestModeFixture(t)
	results := sendNATSRequest(client, []byte("input"), 2*time.Second)

	runnerMessage := receiveNATSRunnerMessage(t, messages)
	runnerMessage.SetData([]byte("final output"))
	if err := runnerMessage.AckSource(true); err != nil {
		t.Fatalf("failed to acknowledge request: %v", err)
	}

	select {
	case result := <-results:
		if result.err != nil {
			t.Fatalf("request failed: %v", result.err)
		}
		if string(result.data) != "final output" {
			t.Fatalf("unexpected response: %q", result.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for response to the original requester")
	}
}

func TestNATSRequestModeHonorsDisabledSuccessReply(t *testing.T) {
	messages, client := startNATSRequestModeFixture(t)
	results := sendNATSRequest(client, []byte("input"), 250*time.Millisecond)

	runnerMessage := receiveNATSRunnerMessage(t, messages)
	if err := runnerMessage.AckSource(false); err != nil {
		t.Fatalf("failed to acknowledge request without reply: %v", err)
	}

	select {
	case result := <-results:
		if result.err == nil {
			t.Fatalf("expected no success reply, got %q", result.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request did not finish at the caller's timeout")
	}
}

func TestNATSRequestModeRepliesWithGenericErrorOnFailure(t *testing.T) {
	messages, client := startNATSRequestModeFixture(t)
	results := sendNATSRequest(client, []byte("input"), 2*time.Second)

	runnerMessage := receiveNATSRunnerMessage(t, messages)
	if err := runnerMessage.Nak(); err != nil {
		t.Fatalf("failed to reject request: %v", err)
	}

	select {
	case result := <-results:
		if result.err != nil {
			t.Fatalf("request failed before receiving error response: %v", result.err)
		}
		if string(result.data) != `{"error":"request processing failed"}` {
			t.Fatalf("unexpected error response: %q", result.data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for generic error response")
	}
}

func TestNATSRequestModeProcessesMessagesWithoutReplyOneWay(t *testing.T) {
	messages, client := startNATSRequestModeFixture(t)
	if err := client.Publish(testSubject, []byte("one-way")); err != nil {
		t.Fatalf("failed to publish one-way message: %v", err)
	}
	if err := client.Flush(); err != nil {
		t.Fatalf("failed to flush one-way message: %v", err)
	}

	runnerMessage := receiveNATSRunnerMessage(t, messages)
	data, err := runnerMessage.GetData()
	if err != nil {
		t.Fatalf("failed to read one-way message: %v", err)
	}
	if string(data) != "one-way" {
		t.Fatalf("unexpected one-way message: %q", data)
	}
	if err := runnerMessage.AckSource(true); err != nil {
		t.Fatalf("one-way message acknowledgement failed: %v", err)
	}

	if err := client.Publish(testSubject, []byte("one-way failure")); err != nil {
		t.Fatalf("failed to publish one-way failure message: %v", err)
	}
	if err := client.Flush(); err != nil {
		t.Fatalf("failed to flush one-way failure message: %v", err)
	}

	runnerMessage = receiveNATSRunnerMessage(t, messages)
	if err := runnerMessage.Nak(); err != nil {
		t.Fatalf("one-way message rejection failed: %v", err)
	}
}

func mustNewNATSSource(t *testing.T, opts map[string]any) *NATSSource {
	t.Helper()
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(opts, cfg); err != nil {
		t.Fatalf("failed to parse source config: %v", err)
	}
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf(errUnexpected, err)
	}
	natsSrc, ok := src.(*NATSSource)
	if !ok {
		t.Fatalf("expected *NATSSource, got %T", src)
	}
	return natsSrc
}

type natsRequestResult struct {
	data []byte
	err  error
}

func startNATSRequestModeFixture(t *testing.T) (<-chan *message.RunnerMessage, *natsc.Conn) {
	t.Helper()
	address, cleanup := startNATSServer(t)
	t.Cleanup(cleanup)

	source := mustNewNATSSource(t, map[string]any{
		"address": address,
		"subject": testSubject,
		"mode":    "request",
	})
	messages, err := source.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf("failed to start request-mode source: %v", err)
	}
	if err := source.nc.Flush(); err != nil {
		t.Fatalf("failed to flush request-mode subscription: %v", err)
	}
	t.Cleanup(func() {
		if err := source.Close(); err != nil {
			t.Errorf("failed to close request-mode source: %v", err)
		}
	})

	client, err := natsc.Connect(address)
	if err != nil {
		t.Fatalf("failed to connect request client: %v", err)
	}
	t.Cleanup(client.Close)
	return messages, client
}

func sendNATSRequest(client *natsc.Conn, data []byte, timeout time.Duration) <-chan natsRequestResult {
	results := make(chan natsRequestResult, 1)
	go func() {
		response, err := client.Request(testSubject, data, timeout)
		if err != nil {
			results <- natsRequestResult{err: err}
			return
		}
		results <- natsRequestResult{data: response.Data}
	}()
	return results
}

func receiveNATSRunnerMessage(t *testing.T, messages <-chan *message.RunnerMessage) *message.RunnerMessage {
	t.Helper()
	select {
	case runnerMessage := <-messages:
		return runnerMessage
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for source message")
		return nil
	}
}

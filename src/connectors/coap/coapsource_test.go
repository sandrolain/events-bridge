package main

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"testing"
	"time"

	coapmessage "github.com/plgd-dev/go-coap/v3/message"
	coapcodes "github.com/plgd-dev/go-coap/v3/message/codes"
	coaptcp "github.com/plgd-dev/go-coap/v3/tcp"
	coapudp "github.com/plgd-dev/go-coap/v3/udp"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

const (
	testPath = "/ingest"
)

func TestCoAPSourceCanRestartAfterClose(t *testing.T) {
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	address := packet.LocalAddr().String()
	require.NoError(t, packet.Close())
	baseline := runtime.NumGoroutine()
	cfg := &SourceConfig{Protocol: CoAPProtocolUDP, Address: address, Path: testPath, Method: "POST", Timeout: time.Second}

	for i := 0; i < 3; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		stream, err := source.Produce(context.Background(), 0)
		require.NoError(t, err)
		require.NotNil(t, stream)
		require.NoError(t, source.Close())
		require.NoError(t, source.Close())
	}

	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 10*time.Millisecond)
}

func TestCoAPSourceCloseUnblocksUnreadOutput(t *testing.T) {
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	address := packet.LocalAddr().String()
	require.NoError(t, packet.Close())
	source, err := NewSource(&SourceConfig{Protocol: CoAPProtocolUDP, Address: address, Path: testPath, Method: "POST", Timeout: time.Second})
	require.NoError(t, err)
	_, err = source.Produce(context.Background(), 0)
	require.NoError(t, err)
	requestCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		client, dialErr := coapudp.Dial(address)
		if dialErr != nil {
			result <- dialErr
			return
		}
		defer client.Close()
		_, postErr := client.Post(requestCtx, testPath, coapmessage.AppJSON, bytes.NewReader([]byte("{}")))
		result <- postErr
	}()
	time.Sleep(50 * time.Millisecond)
	closed := make(chan error, 1)
	go func() { closed <- source.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close blocked while output had no reader")
	}
	cancel()
	select {
	case <-result:
	case <-time.After(time.Second):
		t.Fatal("CoAP request remained blocked after Close")
	}
}

const (
	errPostFailed    = "post failed: %v"
	errUDPDial       = "udp dial failed: %v"
	errTCPDial       = "tcp dial failed: %v"
	errNilRunnerMsg  = "received nil runner message"
	errClientTimeout = "timeout waiting for client response"
)

func TestSourceSettlementCapabilities(t *testing.T) {
	got := (&CoAPSource{}).SettlementCapabilities()
	if !got.Ack || !got.Nak || !got.Reply {
		t.Fatalf("SettlementCapabilities() = %+v, want ACK, NAK, and reply support", got)
	}
}

func startCoAPSource(t *testing.T, protocol CoAPProtocol, addr string, method string, timeout time.Duration) (<-chan *message.RunnerMessage, func()) {
	t.Helper()
	opts := map[string]any{
		"protocol": string(protocol),
		"address":  addr,
		"path":     testPath,
		"method":   method,
		"timeout":  timeout.String(),
	}
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(opts, cfg); err != nil {
		t.Fatalf("failed to parse source config: %v", err)
	}
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("failed to create source: %v", err)
	}
	ch, err := src.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf("failed to start source: %v", err)
	}
	// small delay to ensure server bind
	time.Sleep(150 * time.Millisecond)
	return ch, func() {
		if err := src.Close(); err != nil {
			t.Logf("failed to close source: %v", err)
		}
	}
}

func TestCoAPSourceUDPAckChanged(t *testing.T) {
	addr := "127.0.0.1:56841"
	ch, stop := startCoAPSource(t, CoAPProtocolUDP, addr, "POST", 2*time.Second)
	defer stop()

	// Start client request in background
	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coapudp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		payload := []byte("hello-udp-ack")
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader(payload))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	rm := <-ch
	if rm == nil {
		t.Fatal(errNilRunnerMsg)
	}
	if err := rm.Ack(nil); err != nil {
		t.Fatalf("failed to ack: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.Changed {
			t.Fatalf("expected Changed, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal(errClientTimeout)
	}
}

func TestCoAPSourceUDPNakInternalError(t *testing.T) {
	addr := "127.0.0.1:56843"
	ch, stop := startCoAPSource(t, CoAPProtocolUDP, addr, "POST", 2*time.Second)
	defer stop()

	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coapudp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader([]byte("nak")))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	rm := <-ch
	if rm == nil {
		t.Fatal(errNilRunnerMsg)
	}
	if err := rm.Nak(); err != nil {
		t.Fatalf("failed to nak: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.InternalServerError {
			t.Fatalf("expected InternalServerError, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal(errClientTimeout)
	}
}

func TestCoAPSourceUDPReplyContentJSON(t *testing.T) {
	addr := "127.0.0.1:56845"
	ch, stop := startCoAPSource(t, CoAPProtocolUDP, addr, "POST", 2*time.Second)
	defer stop()

	expected := []byte(`{"ok":true}`)

	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coapudp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader([]byte("ping")))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	rm := <-ch
	if rm == nil {
		t.Fatal(errNilRunnerMsg)
	}
	rm.SetData(expected)
	rm.AddMetadata("Content-Type", "application/json")
	if err := rm.AckSource(true); err != nil {
		t.Fatalf("failed to reply source: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.Content {
			t.Fatalf("expected Content, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal(errClientTimeout)
	}
}

func TestCoAPSourceUDPTimeoutGatewayTimeout(t *testing.T) {
	addr := "127.0.0.1:56847"
	ch, stop := startCoAPSource(t, CoAPProtocolUDP, addr, "POST", 200*time.Millisecond)
	defer stop()
	_ = ch // we will read once to avoid blocking

	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coapudp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader([]byte("timeout")))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	// Read the message but do not respond to trigger timeout
	rm := <-ch
	if rm == nil {
		t.Fatal(errNilRunnerMsg)
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.GatewayTimeout {
			t.Fatalf("expected GatewayTimeout, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal(errClientTimeout)
	}
}

func TestCoAPSourceTCPAckChanged(t *testing.T) {
	addr := "127.0.0.1:56842"
	ch, stop := startCoAPSource(t, CoAPProtocolTCP, addr, "POST", 2*time.Second)
	defer stop()

	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coaptcp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		payload := []byte("hello-tcp-ack")
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader(payload))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	rm := <-ch
	if rm == nil {
		t.Fatal(errNilRunnerMsg)
	}
	if err := rm.Ack(nil); err != nil {
		t.Fatalf("failed to ack: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.Changed {
			t.Fatalf("expected Changed, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal(errClientTimeout)
	}
}

func TestCoAPSourceTCPReplyContentJSON(t *testing.T) {
	addr := "127.0.0.1:56846"
	ch, stop := startCoAPSource(t, CoAPProtocolTCP, addr, "POST", 2*time.Second)
	defer stop()

	expected := []byte(`{"ok":true}`)

	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coaptcp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader([]byte("ping")))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	rm := <-ch
	if rm == nil {
		t.Fatal(errNilRunnerMsg)
	}
	rm.SetData(expected)
	rm.AddMetadata("Content-Type", "application/json")
	if err := rm.AckSource(true); err != nil {
		t.Logf("failed to reply source: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.Content {
			t.Fatalf("expected Content, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for client response")
	}
}

func TestCoAPSourceTCPTimeoutGatewayTimeout(t *testing.T) {
	addr := "127.0.0.1:56848"
	ch, stop := startCoAPSource(t, CoAPProtocolTCP, addr, "POST", 200*time.Millisecond)
	defer stop()
	_ = ch

	respCh := make(chan coapcodes.Code, 1)
	errCh := make(chan error, 1)
	go func() {
		cli, err := coaptcp.Dial(addr)
		if err != nil {
			errCh <- err
			return
		}
		defer cli.Close() //nolint:errcheck
		resp, err := cli.Post(context.Background(), testPath, coapmessage.AppJSON, bytes.NewReader([]byte("timeout")))
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp.Code()
	}()

	rm := <-ch
	if rm == nil {
		t.Fatalf("received nil runner message")
	}

	select {
	case err := <-errCh:
		t.Fatalf(errPostFailed, err)
	case code := <-respCh:
		if code != coapcodes.GatewayTimeout {
			t.Fatalf("expected GatewayTimeout, got: %v", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for client response")
	}
}

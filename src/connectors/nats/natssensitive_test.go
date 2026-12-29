package main

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

func TestNATSFailureRecordDropsConfiguredTokenHeader(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	token, err := jwks.CreateValidToken(jwtgo.MapClaims{"iss": "issuer", "aud": "audience", "sub": "user", "exp": time.Now().Add(time.Hour).Unix()})
	require.NoError(t, err)

	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: jetStreamDir(t), NoSystemAccount: true})
	require.NoError(t, err)
	go srv.Start()
	defer func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	}()
	require.True(t, srv.ReadyForConnections(5*time.Second))
	tcpAddr, ok := srv.Addr().(*net.TCPAddr)
	require.True(t, ok)
	address := "nats://127.0.0.1:" + strconv.Itoa(tcpAddr.Port)

	nc, err := nats.Connect(address)
	require.NoError(t, err)
	defer nc.Close()
	js, err := nc.JetStream()
	require.NoError(t, err)
	// Memory storage: the file store can still write consumer state after shutdown, while the test removes its directory.
	_, err = js.AddStream(&nats.StreamConfig{Name: "STREAM", Subjects: []string{"stream"}, Storage: nats.MemoryStorage})
	require.NoError(t, err)
	_, err = js.AddConsumer("STREAM", &nats.ConsumerConfig{Durable: "consumer", AckPolicy: nats.AckExplicitPolicy, MemoryStorage: true})
	require.NoError(t, err)

	require.NoError(t, nc.Flush())
	idleSubscriptions := srv.NumSubscriptions()

	for _, tc := range []struct {
		name, subject string
		extra         map[string]any
	}{
		{name: "subscribe", subject: "core"},
		{name: "request", subject: "request", extra: map[string]any{"mode": "request"}},
		{name: "jetstream", subject: "stream", extra: map[string]any{"stream": "STREAM", "consumer": "consumer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := map[string]any{
				"address": address, "subject": tc.subject,
				"jwt": map[string]any{"enabled": true, "jwksUrl": jwks.URL(), "issuer": "issuer", "audience": "audience", "tokenMetadataKey": "X-Jwt"},
			}
			for k, v := range tc.extra {
				opts[k] = v
			}
			cfg := new(SourceConfig)
			require.NoError(t, utils.ParseConfig(opts, cfg))
			source, err := NewSource(cfg)
			require.NoError(t, err)
			// The previous source may still be unsubscribing.
			require.Eventually(t, func() bool { return srv.NumSubscriptions() == idleSubscriptions }, 5*time.Second, 10*time.Millisecond)
			messages, err := source.Produce(context.Background(), 1)
			require.NoError(t, err)
			defer func() { require.NoError(t, source.Close()) }()
			require.Eventually(t, func() bool { return srv.NumSubscriptions() > idleSubscriptions }, 5*time.Second, 10*time.Millisecond)

			out := nats.NewMsg(tc.subject)
			out.Header.Set("X-Jwt", token)
			out.Header.Set("X-Tag", "kept")
			require.NoError(t, nc.PublishMsg(out))

			select {
			case msg := <-messages:
				record, err := message.NewFailureRecord(msg, nil)
				require.NoError(t, err)
				meta, err := record.GetMetadata()
				require.NoError(t, err)
				require.NotContains(t, meta, "X-Jwt")
				require.Equal(t, "kept", meta["X-Tag"])
				sourceMeta, err := record.GetSourceMetadata()
				require.NoError(t, err)
				require.NotContains(t, sourceMeta, "X-Jwt")

				// The normal pipeline still sees the token.
				pipeline, err := msg.GetMetadata()
				require.NoError(t, err)
				require.Equal(t, token, pipeline["X-Jwt"])
			case <-time.After(10 * time.Second):
				t.Fatal("no message received")
			}
		})
	}
}

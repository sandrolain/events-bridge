package main

import (
	"context"
	"testing"
	"time"

	mqttc "github.com/eclipse/paho.mqtt.golang"
	jwtgo "github.com/golang-jwt/jwt/v5"
	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/require"
)

// The MQTT source only provides the topic as metadata before authentication, so the token
// travels in the topic.
func TestMQTTFailureRecordDropsConfiguredTokenKey(t *testing.T) {
	jwks := jwtauth.SetupMockJWKSServer(t)
	defer jwks.Close()
	token, err := jwks.CreateValidToken(jwtgo.MapClaims{"iss": "issuer", "aud": "audience", "sub": "user", "exp": time.Now().Add(time.Hour).Unix()})
	require.NoError(t, err)

	addr, cleanup := startMochi(t)
	defer cleanup()

	source := mustNewMQTTSource(t, map[string]any{
		"address": addr, "topic": "#", "clientId": "sensitive",
		"jwt": map[string]any{"enabled": true, "jwksUrl": jwks.URL(), "issuer": "issuer", "audience": "audience", "tokenMetadataKey": "topic"},
	})
	messages, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()

	publisher := mqttc.NewClient(mqttc.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("sensitive-pub"))
	connect := publisher.Connect()
	require.True(t, connect.WaitTimeout(3*time.Second))
	require.NoError(t, connect.Error())
	defer publisher.Disconnect(250)
	publish := publisher.Publish(token, 0, false, []byte("payload"))
	require.True(t, publish.WaitTimeout(3*time.Second))
	require.NoError(t, publish.Error())

	select {
	case msg := <-messages:
		defer func() { require.NoError(t, msg.Ack(nil)) }()
		record, err := message.NewFailureRecord(msg, nil)
		require.NoError(t, err)
		meta, err := record.GetMetadata()
		require.NoError(t, err)
		require.NotContains(t, meta, "topic")
		require.Equal(t, "user", meta["eb-jwt-sub"])
		sourceMeta, err := record.GetSourceMetadata()
		require.NoError(t, err)
		require.NotContains(t, sourceMeta, "topic")

		// The normal pipeline still sees the token.
		pipeline, err := msg.GetMetadata()
		require.NoError(t, err)
		require.Equal(t, token, pipeline["topic"])
	case <-time.After(5 * time.Second):
		t.Fatal("no message received")
	}
}

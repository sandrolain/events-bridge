//go:build integration

package main

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/stretchr/testify/require"
)

func TestRedisSourcesReceiveAfterOutageIntegration(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: redisAddress})
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	for name, tc := range map[string]struct {
		cfg     SourceConfig
		publish func(string) error
	}{
		"channel": {
			cfg:     SourceConfig{Channel: "outage:channel"},
			publish: func(payload string) error { return client.Publish(t.Context(), "outage:channel", payload).Err() },
		},
		"stream": {
			cfg: SourceConfig{Stream: "outage:stream", StreamDataKey: "data", ConsumerGroup: "outage-group", ConsumerName: "outage-consumer", LastID: ">"},
			publish: func(payload string) error {
				return client.XAdd(t.Context(), &redis.XAddArgs{Stream: "outage:stream", Values: map[string]any{"data": payload}}).Err()
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			proxy := testutil.NewProxy(t, redisAddress)
			testutil.ReceiveThroughOutage(t, func() testutil.OutageSource {
				cfg := tc.cfg
				cfg.Address = proxy.Address
				source, err := NewSource(&cfg)
				require.NoError(t, err)
				faultAware, ok := source.(testutil.OutageSource)
				require.True(t, ok)
				return faultAware
			}, tc.publish, func() {
				proxy.Stop()
				time.Sleep(2 * time.Second)
				proxy.Start(t)
			})
		})
	}
}

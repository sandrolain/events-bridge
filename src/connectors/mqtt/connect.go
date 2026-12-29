package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// connectTimeout limits the first connection. The client retries during this time.
const connectTimeout = 15 * time.Second

// recordConnectErrors returns a function that reports the last failed connection attempt.
func recordConnectErrors(opts *mqtt.ClientOptions) func() error {
	var last atomic.Pointer[error]
	opts.SetConnectionNotificationHandler(func(_ mqtt.Client, notification mqtt.ConnectionNotification) {
		if failed, ok := notification.(mqtt.ConnectionNotificationFailed); ok && failed.Reason != nil {
			last.Store(&failed.Reason)
		}
	})
	return func() error {
		if err := last.Load(); err != nil {
			return *err
		}
		return errors.New("the broker did not answer")
	}
}

// connect waits for the first connection. Without a limit, a wrong password or an unreachable
// broker would block the start of the bridge, because the client retries until it succeeds.
func connect(ctx context.Context, client mqtt.Client, timeout time.Duration, lastError func() error) error {
	token := client.Connect()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-token.Done():
		if err := token.Error(); err != nil {
			return fmt.Errorf("failed to connect to MQTT broker: %w", err)
		}
		return nil
	case <-ctx.Done():
		go client.Disconnect(0) // it can wait for the attempt in progress
		return ctx.Err()
	case <-timer.C:
		go client.Disconnect(0) // it can wait for the attempt in progress
		return fmt.Errorf("failed to connect to MQTT broker in %s: %w", timeout, lastError())
	}
}

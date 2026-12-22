// Package main is a runner plugin used by the bridge tests. It returns a permanent error so the
// test can check that the host recognises the marker across the plugin boundary.
package main

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type permanentRunner struct {
	calls atomic.Int32
}

func (r *permanentRunner) Process(context.Context, *message.RunnerInput) error {
	r.calls.Add(1)
	return message.Permanent(errors.New("plugin rejects payload"))
}

func (r *permanentRunner) Close() error { return nil }

// Calls reports how many times Process ran. The host reads it through a method set on the plugin type.
func (r *permanentRunner) Calls() int { return int(r.calls.Load()) }

type config struct{}

// NewRunnerConfig returns the empty options struct for the plugin.
func NewRunnerConfig() any { return &config{} }

// NewRunner builds the runner.
func NewRunner(any) (connectors.Runner, error) { return &permanentRunner{}, nil }

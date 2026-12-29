package testutil

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

// OutageSource is a source that reports its faults.
type OutageSource interface {
	Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error)
	SetFaultHandler(func(error))
	Close() error
}

// ReceiveThroughOutage checks that events arrive before and after an outage. Like the bridge, it
// builds the source again when the source reports a fault. A source that stays silent without a
// fault fails the test.
func ReceiveThroughOutage(t testing.TB, newSource func() OutageSource, publish func(payload string) error, outage func()) {
	t.Helper()
	r := &outageReceiver{t: t, newSource: newSource, publish: publish, faults: make(chan error, 16)}
	if err := r.open(); err != nil {
		t.Fatalf("start source: %v", err)
	}
	defer r.close()
	r.receive("before-outage")
	outage()
	r.receive("after-outage")
}

type outageReceiver struct {
	t         testing.TB
	newSource func() OutageSource
	publish   func(string) error
	faults    chan error
	source    OutageSource
	events    <-chan *message.RunnerMessage
}

func (r *outageReceiver) open() (err error) {
	r.source = r.newSource()
	r.source.SetFaultHandler(r.report)
	r.events, err = r.source.Produce(r.t.Context(), 1)
	return err
}

func (r *outageReceiver) report(err error) {
	select {
	case r.faults <- err:
	default: // the source is already reported
	}
}

func (r *outageReceiver) close() {
	if err := r.source.Close(); err != nil {
		r.t.Logf("close source: %v", err)
	}
}

// receive publishes payload until it arrives, because the source may not be ready for the first one.
func (r *outageReceiver) receive(payload string) {
	r.t.Helper()
	const limit = 60 * time.Second
	deadline := time.After(limit)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case event, ok := <-r.events:
			if !ok {
				r.events = nil // the fault, or the limit, follows
			} else if r.contains(event, payload) {
				return
			}
		case err := <-r.faults:
			r.t.Logf("source fault: %v", err)
			r.close()
			if err := r.open(); err != nil {
				time.Sleep(500 * time.Millisecond)
				r.report(err)
			}
		case <-ticker.C:
			if err := r.publish(payload); err != nil {
				r.t.Logf("publish: %v", err)
			}
		case <-deadline:
			r.t.Fatalf("no event %q after %s", payload, limit)
		}
	}
}

func (r *outageReceiver) contains(event *message.RunnerMessage, payload string) bool {
	r.t.Helper()
	data, err := event.GetData()
	if err != nil {
		r.t.Fatalf("read event: %v", err)
	}
	if err := event.Ack(nil); err != nil {
		r.t.Logf("ack event: %v", err)
	}
	return bytes.Contains(data, []byte(payload))
}

// RequireLimitWhenFrozen checks that a connected runner returns an error within limit when its
// server stops answering, and works again afterwards.
func RequireLimitWhenFrozen(t testing.TB, proxy *Proxy, limit time.Duration, process func() error) {
	t.Helper()
	if err := process(); err != nil {
		t.Fatalf("process before the freeze: %v", err)
	}
	proxy.Freeze()
	defer proxy.Resume()
	done := make(chan error, 1)
	go func() { done <- process() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("process succeeded with a frozen server")
		}
	case <-time.After(limit):
		t.Fatalf("process still waits after %s", limit)
	}
	proxy.Resume()
	deadline := time.Now().Add(20 * time.Second)
	for {
		err := process()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process after the freeze: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

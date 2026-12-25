package bridge

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
)

func enableAfterReplyDashboard(t *testing.T, b *EventsBridge) *dashboard.Store {
	t.Helper()
	store, err := dashboard.OpenStore(config.DashboardConfig{
		DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"),
		Retention:    "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	b.dashboardStore = store
	b.afterReplyRunners[0].Config.CaptureLogs = true
	return store
}

func dashboardRuns(t *testing.T, store *dashboard.Store, count int) []dashboard.Run {
	t.Helper()
	page, err := store.ListRuns(context.Background(), 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Runs) != count || page.Total != int64(count) {
		t.Fatalf("dashboard runs = %+v, want %d", page, count)
	}
	return page.Runs
}

func startDashboardTestBridge(t *testing.T, b *EventsBridge, unblock func()) func() {
	t.Helper()
	done := make(chan struct{})
	var err error
	go func() {
		defer close(done)
		err = b.Run(context.Background())
	}()
	t.Cleanup(func() {
		unblock()
		waitFor(t, done, "bridge cleanup")
	})
	return func() {
		t.Helper()
		waitFor(t, done, "bridge Run")
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestAfterReplyDashboardOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   pipelineOutcome
		jobErr error
		filter bool
	}{
		{name: "success", want: pipelineCompleted},
		{name: "failure", want: pipelineFailed, jobErr: errors.New("job failed")},
		{name: "filtered", want: pipelineFiltered, filter: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			job := &closeCountingRunner{process: func(context.Context) error {
				close(started)
				<-release
				return tc.jobErr
			}}
			b := newAfterReplyBridge(job, newSignalMessage())
			if tc.filter {
				b.afterReplyRunners[0].FilterEvaluator = mustEvaluator(t, "false")
			}
			store := enableAfterReplyDashboard(t, b)
			wait := startDashboardTestBridge(t, b, unblock)
			waitFor(t, started, "blocked afterReply job")
			before := dashboardRuns(t, store, 1)[0]
			if before.Outcome != "running" || !before.FinishedAt.IsZero() {
				t.Fatalf("blocked job run = %+v, want running", before)
			}
			unblock()
			wait()
			after := dashboardRuns(t, store, 1)[0]
			if after.ID != before.ID || after.Outcome != string(tc.want) || after.FinishedAt.IsZero() {
				t.Fatalf("finished job run = %+v, want %s for %s", after, tc.want, before.ID)
			}
		})
	}
}

func TestAfterReplyDashboardQueueDrop(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	signalStarted := sync.OnceFunc(func() { close(started) })
	job := &closeCountingRunner{process: func(context.Context) error {
		signalStarted()
		<-release
		return nil
	}}
	b := newAfterReplyBridge(job)
	store := enableAfterReplyDashboard(t, b)
	drops := &dropSignal{Observer: telemetry.NoopObserver(), dropped: make(chan struct{}, 1)}
	b.metrics = drops
	events := make(chan *message.RunnerMessage, 3)
	b.source = &channelSource{events: events}
	closeSource := sync.OnceFunc(func() { close(events) })
	wait := startDashboardTestBridge(t, b, func() {
		closeSource()
		unblock()
	})

	send := func(commit string) {
		events <- message.NewRunnerMessage(testutil.NewAdapter([]byte("payload"), map[string]string{"git.commit": commit}))
	}
	send("active")
	waitFor(t, started, "first afterReply job")
	send("queued")
	send("dropped")
	waitFor(t, drops.dropped, "full queue drop")
	closeSource()
	unblock()
	wait()

	want := map[string]pipelineOutcome{"active": pipelineCompleted, "queued": pipelineCompleted, "dropped": pipelineFailed}
	for _, run := range dashboardRuns(t, store, 3) {
		if run.Outcome != string(want[run.Commit]) || run.FinishedAt.IsZero() {
			t.Errorf("run for %s = %+v, want %s", run.Commit, run, want[run.Commit])
		}
		delete(want, run.Commit)
	}
	if len(want) != 0 || job.calls.Load() != 2 {
		t.Fatalf("missing runs = %v, job calls = %d", want, job.calls.Load())
	}
}

func TestAfterReplyDashboardDrainCancellation(t *testing.T) {
	job := &closeCountingRunner{process: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	b := newAfterReplyBridge(job, newSignalMessage())
	b.cfg.AfterReply.DrainTimeout = 20 * time.Millisecond
	store := enableAfterReplyDashboard(t, b)
	runBridge(t, b)
	waitFor(t, b.afterReplyDone, "cancelled worker exit")
	run := dashboardRuns(t, store, 1)[0]
	if run.Outcome != string(pipelineCancelled) || run.FinishedAt.IsZero() {
		t.Fatalf("cancelled job run = %+v, want cancelled", run)
	}
}

func TestPipelineComponentIDScoping(t *testing.T) {
	if got := pipelineComponentID("", runnerLogComponentID(0, "copy")); got != "runner-0-copy" {
		t.Fatalf("default pipeline component ID = %q", got)
	}
	alpha := pipelineComponentID("alpha", runnerLogComponentID(0, "copy"))
	beta := pipelineComponentID("beta", runnerLogComponentID(0, "copy"))
	if alpha != "alpha/runner-0-copy" || beta != "beta/runner-0-copy" || alpha == beta {
		t.Fatalf("pipeline component IDs = %q and %q", alpha, beta)
	}
}

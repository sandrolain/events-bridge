package telemetry

import (
	"context"
	"testing"
	"time"
)

func TestLocalMetricsCollectsBoundedWindowSamples(t *testing.T) {
	metrics, err := NewLocalMetrics(time.Hour, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := metrics.Shutdown(); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	})

	metrics.AfterReplyOutcome("succeeded")
	metrics.AfterReplyOutcome("arbitrary")
	metrics.AfterReplyQueueDepth(2)
	metrics.OnFailureOutcome("delivered")
	metrics.OnFailureOutcome("failed")
	metrics.OnFailureOutcome("arbitrary")
	metrics.EventAdmitted()
	metrics.RunnerCall(1, "docker", 25*time.Millisecond)
	metrics.RunnerInFlight(1, "docker", 1)
	metrics.RunnerOutcome(1, "docker", "succeeded")
	metrics.PipelineDuration("completed", 100*time.Millisecond)
	metrics.HTTPRequestQueue(25 * time.Millisecond)
	metrics.HTTPRequestOutcome("filtered")
	metrics.HTTPRequestOutcome("/high-cardinality-path")
	metrics.HTTPRequestSaturation("concurrent")
	metrics.HTTPRequestSaturation("/high-cardinality-path")
	metrics.Publication("succeeded")
	metrics.sample(time.Now())

	snapshot := metrics.Snapshot()
	if snapshot.WindowMS != time.Hour.Milliseconds() || snapshot.SampleIntervalMS != time.Hour.Milliseconds() {
		t.Fatalf("snapshot window/interval = %d/%d; want 1h/1h", snapshot.WindowMS, snapshot.SampleIntervalMS)
	}
	if len(snapshot.Samples) != 1 {
		t.Fatalf("sample count = %d; want 1", len(snapshot.Samples))
	}
	sample := snapshot.Samples[0]
	if sample.AfterReplyOutcomes["succeeded"] != 1 || sample.AfterReplyOutcomes["unknown"] != 1 || sample.AfterReplyQueueDepth != 2 {
		t.Fatalf("afterReply metrics = %+v", sample)
	}
	if sample.OnFailureOutcomes["delivered"] != 1 || sample.OnFailureOutcomes["failed"] != 1 || sample.OnFailureOutcomes["unknown"] != 1 {
		t.Fatalf("onFailure metrics = %+v", sample.OnFailureOutcomes)
	}
	if sample.Admitted != 1 || sample.PipelineOutcomes["completed"] != 1 || sample.Publications["succeeded"] != 1 {
		t.Fatalf("sample counts = %+v; want one admitted/completed/published", sample)
	}
	if sample.HTTPRequestQueueCount != 1 || sample.HTTPRequestQueueTotalMS != 25 || sample.HTTPRequestOutcomes["filtered"] != 1 || sample.HTTPRequestOutcomes["unknown"] != 1 || sample.HTTPSaturation["concurrent"] != 1 || sample.HTTPSaturation["unknown"] != 1 {
		t.Fatalf("HTTP request metrics = %+v; want fixed low-cardinality labels", sample)
	}
	runner, ok := sample.Runners["1:docker"]
	if !ok || runner.Calls != 1 || runner.DurationCount != 1 || runner.InFlight != 1 || runner.Outcomes["succeeded"] != 1 {
		t.Fatalf("runner sample = %+v; want call, duration, in-flight and outcome", runner)
	}
	if sample.HeapAllocBytes == 0 {
		t.Fatal("heap allocation sample = 0; want runtime heap measurement")
	}

	sample.PipelineOutcomes["completed"] = 99
	if got := metrics.Snapshot().Samples[0].PipelineOutcomes["completed"]; got != 1 {
		t.Fatalf("mutating returned sample changed retained data: completed = %d", got)
	}
}

func TestLocalMetricsSamplesEventEmitsAndBrokerStats(t *testing.T) {
	metrics, err := NewLocalMetrics(time.Hour, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Shutdown()
	metrics.EventEmit("stored")
	metrics.EventEmit("failed")
	stop := metrics.RegisterBrokerStatsReader(func() BrokerStats {
		return BrokerStats{Queues: map[string]BrokerQueueStats{"consumer/events": {Pending: 2, Delayed: 3, Dead: 1}}, Commits: 8, CommitErrors: 2, CheckpointFailures: 1}
	})
	metrics.sample(time.Now())
	stop()
	sample := metrics.Snapshot().Samples[0]
	if sample.EventEmits["stored"] != 1 || sample.EventEmits["failed"] != 1 {
		t.Fatalf("event emits = %#v", sample.EventEmits)
	}
	if sample.BrokerQueues["consumer/events"] != (BrokerQueueStats{Pending: 2, Delayed: 3, Dead: 1}) || sample.BrokerCommits != 8 || sample.BrokerCommitErrors != 2 || sample.BrokerCheckpointFailures != 1 {
		t.Fatalf("broker stats sample = %+v", sample)
	}
}

func TestLocalMetricsBoundsSamplesToConfiguredWindow(t *testing.T) {
	metrics, err := NewLocalMetrics(3*time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = metrics.Shutdown() })

	for i := 0; i < 5; i++ {
		metrics.sample(time.Unix(int64(i), 0))
	}
	if got := len(metrics.Snapshot().Samples); got != 3 {
		t.Fatalf("sample count = %d; want bounded count 3", got)
	}
}

func TestLocalMetricsSeparatePipelineSamples(t *testing.T) {
	metrics, err := NewLocalMetrics(time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Shutdown()
	alpha := ForPipeline(metrics, "alpha").(BoundaryObserver)
	beta := ForPipeline(metrics, "beta").(BoundaryObserver)
	alpha.EventAdmitted()
	alpha.EventAdmitted()
	beta.EventAdmitted()
	metrics.EventAdmitted()
	metrics.sample(time.Now())
	samples := metrics.Snapshot().Samples
	if len(samples) != 3 {
		t.Fatalf("sample count = %d, want default + two named pipelines", len(samples))
	}
	want := map[string]int64{"": 1, "alpha": 2, "beta": 1}
	for _, sample := range samples {
		if got := sample.Admitted; got != want[sample.Pipeline] {
			t.Errorf("pipeline %q admitted = %d, want %d", sample.Pipeline, got, want[sample.Pipeline])
		}
		delete(want, sample.Pipeline)
	}
	if len(want) != 0 {
		t.Fatalf("missing pipeline samples: %v", want)
	}
}

func TestNewCompositeObserverBroadcastsBoundaryAndRunnerMetrics(t *testing.T) {
	metrics, err := NewLocalMetrics(time.Minute, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = metrics.Shutdown() })
	observer := NewCompositeObserver(metrics)

	if !observer.Enabled() {
		t.Fatal("composite observer disabled with an active local observer")
	}
	observer.(AfterReplyObserver).AfterReplyOutcome("filtered")
	observer.(AfterReplyObserver).AfterReplyQueueDepth(1)
	observer.(BoundaryObserver).EventAdmitted()
	observer.(RequestMetricsObserver).HTTPRequestOutcome("success")
	observer.(RequestMetricsObserver).HTTPRequestSaturation("rate_limited")
	ctx := WithBoundaryObserver(context.Background(), observer.(BoundaryObserver))
	RecordPublication(ctx, "succeeded")
	observer.RunnerCall(0, "http", time.Millisecond)
	metrics.sample(time.Now())
	sample := metrics.Snapshot().Samples[0]
	if sample.AfterReplyOutcomes["filtered"] != 1 || sample.AfterReplyQueueDepth != 1 {
		t.Fatalf("afterReply composite = %+v", sample)
	}
	if sample.Admitted != 1 || sample.Publications["succeeded"] != 1 || sample.Runners["0:http"].Calls != 1 || sample.HTTPRequestOutcomes["success"] != 1 || sample.HTTPSaturation["rate_limited"] != 1 {
		t.Fatalf("composite sample = %+v; want boundary and runner measurements", sample)
	}
}

func TestNewCompositeObserverIgnoresTypedNilObservers(t *testing.T) {
	var metrics *LocalMetrics
	observer := NewCompositeObserver(NoopObserver(), metrics)

	if observer.Enabled() {
		t.Fatal("composite observer enabled with only a typed nil observer")
	}

	boundary, ok := observer.(BoundaryObserver)
	if !ok {
		t.Fatal("composite observer does not implement boundary callbacks")
	}
	boundary.EventAdmitted()
}

func TestNewLocalMetricsRejectsInvalidWindow(t *testing.T) {
	for _, test := range []struct {
		window   time.Duration
		interval time.Duration
	}{
		{window: 0, interval: time.Second},
		{window: time.Second, interval: 0},
		{window: time.Second, interval: 2 * time.Second},
	} {
		if _, err := NewLocalMetrics(test.window, test.interval); err == nil {
			t.Fatalf("NewLocalMetrics(%s, %s) error = nil; want validation error", test.window, test.interval)
		}
	}
}

func TestSnapshotDoesNotShareEventMaps(t *testing.T) {
	metrics := &LocalMetrics{samples: []MetricSample{{
		EventEmits:   map[string]int64{EventEmitStored: 1},
		BrokerQueues: map[string]BrokerQueueStats{"consumer/events": {Pending: 1}},
	}}}

	first := metrics.Snapshot().Samples[0]
	delete(first.EventEmits, EventEmitStored)
	delete(first.BrokerQueues, "consumer/events")

	second := metrics.Snapshot().Samples[0]
	if second.EventEmits[EventEmitStored] != 1 || second.BrokerQueues["consumer/events"].Pending != 1 {
		t.Fatalf("snapshot shares maps with the history: %+v", second)
	}
}

func TestCompositeObserverUsesLongestShutdownTimeoutAndPipelineScopes(t *testing.T) {
	short, err := NewLocalMetrics(time.Minute, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	long, err := NewLocalMetrics(2*time.Minute, 5*time.Second)
	if err != nil {
		_ = short.Shutdown()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = short.Shutdown()
		_ = long.Shutdown()
	})
	composite := NewCompositeObserver(short, long)
	if got := composite.ShutdownTimeout(); got != 5*time.Second {
		t.Fatalf("ShutdownTimeout() = %v; want longest observer timeout 5s", got)
	}
	scoped := ForPipeline(composite, "orders")
	scoped.(BoundaryObserver).EventAdmitted()
	short.sample(time.Now())
	long.sample(time.Now())
	for _, observer := range []*LocalMetrics{short, long} {
		samples := observer.Snapshot().Samples
		found := false
		for _, sample := range samples {
			if sample.Pipeline == "orders" && sample.Admitted == 1 {
				found = true
			}
		}
		if !found {
			t.Errorf("scoped observer snapshot = %+v; want one admitted event for orders", samples)
		}
	}
	if _, ok := ForPipeline(composite, "").(CompositeObserver); !ok {
		t.Fatal("empty pipeline name changed the composite observer")
	}
}

package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSlogCaptureCorrelatesConcurrentSourceEvents(t *testing.T) {
	store := testStore(t, 1<<20)
	ctx := context.Background()
	const eventCount = 24
	components := []struct {
		eventID string
		runID   string
	}{
		{eventID: "git-event-a", runID: "run-a"},
		{eventID: "git-event-b", runID: "run-b"},
	}
	for _, component := range components {
		if err := store.CreateRun(ctx, Run{ID: component.runID}); err != nil {
			t.Fatal(err)
		}
	}
	base := slog.New(slog.NewTextHandler(io.Discard, nil))
	capture := NewSlogCapture(store, "source:git", "source", base)
	var workers sync.WaitGroup
	for _, component := range components {
		component := component
		workers.Add(1)
		go func() {
			defer workers.Done()
			logger := capture.LoggerForEvent(component.eventID)
			for i := 0; i < eventCount; i++ {
				logger.Info("Git trigger received",
					"sequence", i,
					"git.url", "https://operator:password@gitea.test/site.git",
					"api_key", "source-secret",
				)
			}
			if err := capture.BindEvent(ctx, component.eventID, component.runID); err != nil {
				t.Errorf("BindEvent(%q): %v", component.eventID, err)
			}
		}()
	}
	workers.Wait()
	capture.Close()

	for _, component := range components {
		subscription, err := store.Subscribe(ctx, component.runID, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(subscription.Replay); got != eventCount {
			t.Fatalf("run %q has %d records, want %d", component.runID, got, eventCount)
		}
		for _, event := range subscription.Replay {
			var record SlogRecord
			if err := json.Unmarshal([]byte(event.Data), &record); err != nil {
				t.Fatalf("decode source slog record: %v", err)
			}
			if record.EventID != component.eventID || record.RunID != component.runID || record.ComponentID != "source:git" {
				t.Fatalf("record correlated to wrong source event: %+v", record)
			}
			encoded, _ := json.Marshal(record)
			if strings.Contains(string(encoded), "password") || strings.Contains(string(encoded), "source-secret") || !strings.Contains(string(encoded), "[REDACTED]") {
				t.Fatalf("source record contains unredacted credentials: %s", encoded)
			}
		}
		subscription.Cancel()
	}
}

func TestSlogCapturePersistsComponentAndAttemptRecords(t *testing.T) {
	store := testStore(t, 1<<20)
	ctx := context.Background()
	runID := "deploy-run"
	if err := store.CreateRun(ctx, Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	base := slog.New(slog.NewTextHandler(io.Discard, nil))
	capture := NewSlogCapture(store, "runner:docker:0", "runner", base)
	logger := capture.Logger()
	logger.Info("runner polling")
	logger.With("run_id", runID, "job_id", "runner:docker:0", "attempt", 2).
		Info("deploy completed", "authorization", "Bearer hidden", "api_key", "hidden-key")
	logger.With("run_id", runID, "job_id", "runner:docker:0", "attempt", 3).
		Info("deploy detail", "payload", strings.Repeat("x", maxSlogRecordBytes))
	capture.Close()

	events, err := store.ListComponentLogs(ctx, "runner:docker:0", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("component log count = %d, want the one unbound polling record", len(events))
	}
	var componentRecord SlogRecord
	if err := json.Unmarshal([]byte(events[0].Data), &componentRecord); err != nil {
		t.Fatal(err)
	}
	if componentRecord.Message != "runner polling" || componentRecord.ComponentType != "runner" {
		t.Fatalf("component record = %+v", componentRecord)
	}

	subscription, err := store.Subscribe(ctx, runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if len(subscription.Replay) != 2 {
		t.Fatalf("run record count = %d, want 2", len(subscription.Replay))
	}
	var foundAttemptTwo, foundBoundedAttemptThree bool
	for _, event := range subscription.Replay {
		var record SlogRecord
		if err := json.Unmarshal([]byte(event.Data), &record); err != nil {
			t.Fatal(err)
		}
		if record.RunID != runID || record.JobID != "runner:docker:0" {
			t.Fatalf("runner record missing execution context: %+v", record)
		}
		switch record.Attempt {
		case 2:
			foundAttemptTwo = true
			if record.Attributes["authorization"] != "[REDACTED]" || record.Attributes["api_key"] != "[REDACTED]" {
				t.Fatalf("sensitive attributes were not redacted: %#v", record.Attributes)
			}
		case 3:
			foundBoundedAttemptThree = record.Message == "slog record exceeded the dashboard size limit" && len(record.Attributes) == 0
		}
	}
	if !foundAttemptTwo || !foundBoundedAttemptThree {
		t.Fatalf("attempt records: attempt 2=%t attempt 3 bounded=%t", foundAttemptTwo, foundBoundedAttemptThree)
	}
}

func TestSlogCaptureStreamsRunRecordsLive(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	runID := "live-run"
	if err := store.CreateRun(ctx, Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	subscription, err := store.Subscribe(ctx, runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	capture := NewSlogCapture(store, "runner:docker:0", "runner", slog.New(slog.NewTextHandler(io.Discard, nil)))
	capture.Logger().With("run_id", runID, "job_id", "runner:docker:0", "attempt", 1).Info("deploy started")
	select {
	case event := <-subscription.Events:
		var record SlogRecord
		if err := json.Unmarshal([]byte(event.Data), &record); err != nil {
			t.Fatal(err)
		}
		if record.Message != "deploy started" || record.RunID != runID || record.Attempt != 1 {
			t.Fatalf("live slog record = %+v", record)
		}
	case <-time.After(time.Second):
		t.Fatal("run subscriber did not receive slog record")
	}
	capture.Close()
}

func TestSlogCaptureGroupsAndConvertsStructuredValues(t *testing.T) {
	store := testStore(t, 1<<20)
	ctx := context.Background()
	capture := NewSlogCapture(store, "runner:worker", "runner", slog.New(slog.NewTextHandler(io.Discard, nil)))
	capture.Logger().With("run_id", "structured-run", "job_id", "job-1", "attempt", "2").
		WithGroup("detail").Info("structured",
		slog.Bool("ready", true),
		slog.Duration("elapsed", 1500*time.Millisecond),
		slog.Float64("ratio", 1.25),
		slog.Int64("count", 9),
		slog.Time("at", time.Date(2026, 12, 27, 12, 0, 0, 0, time.FixedZone("local", 3600))),
		slog.Uint64("bytes", 42),
		slog.Any("custom", errors.New("custom error value")),
		slog.Group("nested", slog.String("password", "hidden"), slog.String("label", "ok")),
	)
	capture.Close()
	events, err := store.ListComponentLogs(ctx, "runner:worker", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("structured record count = %d, want one", len(events))
	}
	var record SlogRecord
	if err := json.Unmarshal([]byte(events[0].Data), &record); err != nil {
		t.Fatal(err)
	}
	if record.RunID != "" || record.JobID != "" || record.Attempt != 0 {
		t.Fatalf("grouped attributes unexpectedly became ungrouped correlation fields: %+v", record)
	}
	if record.Attributes["detail.run_id"] != "structured-run" || record.Attributes["detail.job_id"] != "job-1" || record.Attributes["detail.attempt"] != "2" || record.Attributes["detail.ready"] != true || record.Attributes["detail.elapsed"] != "1.5s" || record.Attributes["detail.ratio"] != 1.25 || record.Attributes["detail.count"] != float64(9) || record.Attributes["detail.bytes"] != float64(42) || record.Attributes["detail.custom"] != "custom error value" {
		t.Fatalf("converted structured values = %#v", record.Attributes)
	}
	if nested, ok := record.Attributes["detail.nested"].(map[string]any); !ok || nested["password"] != "[REDACTED]" || nested["label"] != "ok" {
		t.Fatalf("nested group redaction = %#v", record.Attributes["detail.nested"])
	}
}

func TestSlogCaptureBindingNoOpsAndRecordFallbacks(t *testing.T) {
	store := testStore(t, 4096)
	capture := NewSlogCapture(store, "source", "source", slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := capture.BindEvent(context.Background(), "", "run"); err != nil {
		t.Fatalf("empty event binding = %v; want no-op", err)
	}
	if err := capture.BindEvent(context.Background(), "event", ""); err != nil {
		t.Fatalf("empty run binding = %v; want no-op", err)
	}
	capture.Close()
	if err := capture.BindEvent(context.Background(), "event", "run"); err != nil {
		t.Fatalf("binding after close = %v; want no-op", err)
	}
	if got := bindSlogRecord("not-json", "run", "job"); got != "not-json" {
		t.Fatalf("invalid JSON binding result = %q", got)
	}
	wrongKind := `{"kind":"other","message":"keep"}`
	if got := bindSlogRecord(wrongKind, "run", "job"); got != wrongKind {
		t.Fatalf("non-slog JSON binding result = %q", got)
	}
	bound := bindSlogRecord(`{"kind":"slog","message":"keep"}`, "run", "job")
	var record SlogRecord
	if err := json.Unmarshal([]byte(bound), &record); err != nil || record.RunID != "run" || record.JobID != "job" {
		t.Fatalf("fallback record binding = %+v, err=%v", record, err)
	}
}

func TestSlogCaptureDropsRecordsAfterClose(t *testing.T) {
	capture := NewSlogCapture(testStore(t, 4096), "runner", "runner", slog.New(slog.NewTextHandler(io.Discard, nil)))
	capture.Close()
	capture.Close()
	if err := capture.Logger().Handler().Handle(context.Background(), slog.NewRecord(time.Now(), slog.LevelInfo, "late", 0)); err != nil {
		t.Fatalf("late slog handle returned error: %v", err)
	}
	capture.mu.Lock()
	dropped := capture.dropped
	capture.mu.Unlock()
	if dropped != 1 {
		t.Fatalf("dropped records after close = %d, want 1", dropped)
	}
}

func TestSlogCapturePersistsPipelineScopedComponent(t *testing.T) {
	store := testStore(t, 4096)
	capture := NewSlogCapture(store, "runner:copy", "runner", slog.New(slog.NewTextHandler(io.Discard, nil)), "pipeline-a")
	capture.Logger().Info("started")
	capture.Close()
	components, err := store.ListLogComponentsFiltered(context.Background(), "pipeline-a")
	if err != nil || len(components) != 1 || components[0].Pipeline != "pipeline-a" || components[0].ID != "runner:copy" {
		t.Fatalf("pipeline-scoped slog component = %+v, err=%v", components, err)
	}
}

func TestSlogCaptureUsesDefaultLoggerAndIgnoresEmptyGroup(t *testing.T) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(previous)
	store := testStore(t, 4096)
	capture := NewSlogCapture(store, "source", "source", nil)
	capture.Logger().WithGroup("").Info("empty group")
	capture.Close()
	components, err := store.ListLogComponents(context.Background())
	if err != nil || len(components) != 1 || components[0].ID != "source" {
		t.Fatalf("default logger component records = %+v, err=%v", components, err)
	}
}

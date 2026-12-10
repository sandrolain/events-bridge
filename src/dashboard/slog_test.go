package dashboard

import (
	"context"
	"encoding/json"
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
